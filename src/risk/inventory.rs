use std::collections::HashMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::strategy::Side;

#[derive(Debug, Error)]
pub enum InventoryError {
    #[error("insufficient free balance: need {need:.4}, have {have:.4}")]
    InsufficientFreeBalance { need: f64, have: f64 },
    #[error("kill switch: available_for_kill_check <= 0 (free={free:.4}, pending_redemption={pending:.4})")]
    KillSwitch { free: f64, pending: f64 },
}

pub trait Clock: Send + Sync {
    fn now_ms(&self) -> u64;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        use std::time::{SystemTime, UNIX_EPOCH};
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }
}

#[derive(Debug, Clone)]
pub struct ManualClock {
    now_ms: u64,
}

impl ManualClock {
    pub fn new(start_ms: u64) -> Self {
        Self { now_ms: start_ms }
    }

    pub fn advance_ms(&mut self, delta_ms: u64) {
        self.now_ms = self.now_ms.saturating_add(delta_ms);
    }
}

impl Clock for ManualClock {
    fn now_ms(&self) -> u64 {
        self.now_ms
    }
}

/// True when two condition id strings refer to the same on-chain id (optional `0x`, case-insensitive).
fn condition_ids_equivalent(a: &str, b: &str) -> bool {
    fn norm_hex(s: &str) -> String {
        let t = s.trim();
        let t = t
            .strip_prefix("0x")
            .or_else(|| t.strip_prefix("0X"))
            .unwrap_or(t);
        t.to_ascii_lowercase()
    }
    norm_hex(a) == norm_hex(b)
}

/// Explicit redemption lifecycle for resolved winning positions:
/// HELD → PENDING_REDEMPTION (timer) → REDEEMED.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RedemptionState {
    Held,
    PendingRedemption,
    Redeemed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingRedemption {
    pub state: RedemptionState,
    /// pUSD value that will be credited to free balance when redeemed.
    pub value_pusd: f64,
    /// Cost basis (pUSD) of the winning lots aggregated into this redemption (paper PnL).
    #[serde(default)]
    pub basis_pusd: f64,
    pub pending_started_at_ms: Option<u64>,
    pub redeem_after_ms: u64,
    #[serde(default)]
    pub condition_id: Option<String>,
    #[serde(default)]
    pub market_slug: Option<String>,
}

impl PendingRedemption {
    pub fn new(value_pusd: f64, basis_pusd: f64, redeem_after: Duration) -> Self {
        Self {
            state: RedemptionState::Held,
            value_pusd,
            basis_pusd,
            pending_started_at_ms: None,
            redeem_after_ms: redeem_after.as_millis() as u64,
            condition_id: None,
            market_slug: None,
        }
    }

    pub fn start_pending(&mut self, clock: &dyn Clock) {
        if self.state == RedemptionState::Held {
            self.state = RedemptionState::PendingRedemption;
            self.pending_started_at_ms = Some(clock.now_ms());
        }
    }

    pub fn is_redeem_ready(&self, clock: &dyn Clock) -> bool {
        if self.state != RedemptionState::PendingRedemption {
            return false;
        }
        let Some(t0) = self.pending_started_at_ms else {
            return false;
        };
        clock.now_ms().saturating_sub(t0) >= self.redeem_after_ms
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Lot {
    pub market_slug: String,
    pub side: Side,
    pub token_id: String,
    pub entry_price: f64,
    pub net_shares: f64,
    /// Fee charged in shares (Polymarket Crypto schedule); informational for logs/diagnostics.
    #[serde(default)]
    pub fee_shares: f64,
    pub cost_basis_pusd: f64,
    pub bought_at_ms: u64,
}

/// Binance REST could not resolve an expired held market yet; retry via WS closed klines.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PendingBinanceResolution {
    pub market_slug: String,
    pub slug_ts_secs: i64,
}

/// Economics + counts from [`InventoryTracker::mark_market_resolved`].
#[derive(Debug, Clone, Copy, Default)]
pub struct ResolutionSummary {
    pub resolved_winner_lots: u32,
    pub resolved_loser_lots: u32,
    /// Sum of `cost_basis_pusd` on all lots in this market (premium deployed).
    pub resolved_total_basis_pusd: f64,
    /// Net dollars once winners redeem: `winner_shares - winner_basis - loser_basis`
    /// (matches incremental `realized_pnl_pusd` booked from loser write-off + redemptions).
    pub resolved_expected_net_pnl_pusd: f64,
}

/// Paper inventory / wallet model.
///
/// - `free_pusd`: spendable balance
/// - `locked_pusd`: reserved for in-flight intents (defense-in-depth; paper fills are typically immediate)
/// - `winning_value_pending_redemption_pusd`: resolved winnings waiting on a redemption/settlement delay
#[derive(Debug, Clone)]
pub struct InventoryTracker {
    free_pusd: f64,
    locked_pusd: f64,
    winning_value_pending_redemption_pusd: f64,
    /// Paper only: realized PnL booked at loser resolution and at winner redemption completion.
    realized_pnl_pusd: f64,
    held_lots: Vec<Lot>,
    buy_counts: HashMap<String, u32>,
    pending_redemptions: Vec<PendingRedemption>,
    /// Slugs whose settlement price must come from Binance REST backfill or WS closed klines.
    pending_binance_resolution: Vec<PendingBinanceResolution>,
}

impl InventoryTracker {
    pub fn new_with_free_balance(free_pusd: f64) -> Self {
        Self {
            free_pusd,
            locked_pusd: 0.0,
            winning_value_pending_redemption_pusd: 0.0,
            realized_pnl_pusd: 0.0,
            held_lots: Vec::new(),
            buy_counts: HashMap::new(),
            pending_redemptions: Vec::new(),
            pending_binance_resolution: Vec::new(),
        }
    }

    pub fn realized_pnl_pusd(&self) -> f64 {
        self.realized_pnl_pusd
    }

    pub fn pending_binance_resolution(&self) -> &[PendingBinanceResolution] {
        &self.pending_binance_resolution
    }

    pub fn push_pending_binance_resolution(&mut self, slug: String, slug_ts_secs: i64) {
        if self
            .pending_binance_resolution
            .iter()
            .any(|p| p.market_slug == slug && p.slug_ts_secs == slug_ts_secs)
        {
            return;
        }
        self.pending_binance_resolution.push(PendingBinanceResolution {
            market_slug: slug,
            slug_ts_secs,
        });
    }

    pub fn clear_pending_binance_resolution_for_slug(&mut self, slug: &str) {
        self.pending_binance_resolution
            .retain(|p| p.market_slug != slug);
    }

    pub fn free_balance(&self) -> f64 {
        self.free_pusd
    }

    pub fn locked_balance(&self) -> f64 {
        self.locked_pusd
    }

    pub fn available(&self) -> f64 {
        (self.free_pusd - self.locked_pusd).max(0.0)
    }

    pub fn winning_value_pending_redemption_pusd(&self) -> f64 {
        self.winning_value_pending_redemption_pusd
    }

    pub fn held_lots(&self) -> &[Lot] {
        &self.held_lots
    }

    pub fn buy_counts(&self) -> &HashMap<String, u32> {
        &self.buy_counts
    }

    pub fn pending_redemptions(&self) -> &[PendingRedemption] {
        &self.pending_redemptions
    }

    pub fn from_parts(
        free_pusd: f64,
        locked_pusd: f64,
        winning_value_pending_redemption_pusd: f64,
        realized_pnl_pusd: f64,
        held_lots: Vec<Lot>,
        buy_counts: HashMap<String, u32>,
        pending_redemptions: Vec<PendingRedemption>,
        pending_binance_resolution: Vec<PendingBinanceResolution>,
    ) -> Self {
        Self {
            free_pusd,
            locked_pusd,
            winning_value_pending_redemption_pusd,
            realized_pnl_pusd,
            held_lots,
            buy_counts,
            pending_redemptions,
            pending_binance_resolution,
        }
    }

    /// Atomically finish a paper FAK fill: release the full reservation, spend only `spent_pusd`,
    /// and record the lot. Caller validates `spent_pusd <= notional_reserved` and positive shares.
    pub fn commit_partial_fill(
        &mut self,
        notional_reserved: f64,
        spent_pusd: f64,
        net_shares: f64,
        fee_shares: f64,
        fill_price: f64,
        market_slug: &str,
        side: Side,
        token_id: String,
        clock: &dyn Clock,
    ) -> Result<Lot, InventoryError> {
        if spent_pusd < 0.0 || notional_reserved < 0.0 {
            return Err(InventoryError::InsufficientFreeBalance {
                need: spent_pusd.max(0.0),
                have: self.available(),
            });
        }
        if spent_pusd > notional_reserved + 1e-6 {
            return Err(InventoryError::InsufficientFreeBalance {
                need: spent_pusd,
                have: notional_reserved,
            });
        }

        self.release(notional_reserved);
        self.commit_spend(spent_pusd)?;

        let lot = Lot {
            market_slug: market_slug.to_string(),
            side,
            token_id,
            entry_price: fill_price,
            net_shares,
            fee_shares,
            cost_basis_pusd: spent_pusd,
            bought_at_ms: clock.now_ms(),
        };
        self.record_buy_lot(lot.clone());
        Ok(lot)
    }

    pub fn lots_for_market(&self, slug: &str) -> Vec<Lot> {
        self.held_lots
            .iter()
            .filter(|l| l.market_slug == slug)
            .cloned()
            .collect()
    }

    pub fn count_buys_for_market(&self, slug: &str) -> u32 {
        *self.buy_counts.get(slug).unwrap_or(&0)
    }

    /// Lots held for `slug` on `side` (one BUY fill ⇒ one lot).
    pub fn count_lots_for_side(&self, slug: &str, side: Side) -> u32 {
        self.held_lots
            .iter()
            .filter(|l| l.market_slug == slug && l.side == side)
            .count() as u32
    }

    pub fn record_buy_lot(&mut self, lot: Lot) {
        *self.buy_counts.entry(lot.market_slug.clone()).or_insert(0) += 1;
        self.held_lots.push(lot);
    }

    /// This is the kill-switch check quantity:
    /// free balance plus already-earned but not-yet-redeemed winnings.
    pub fn available_for_kill_check(&self) -> f64 {
        self.free_pusd + self.winning_value_pending_redemption_pusd
    }

    pub fn reserve(&mut self, notional_pusd: f64) -> Result<(), InventoryError> {
        if notional_pusd <= 0.0 {
            return Ok(());
        }
        let have = self.available();
        if have + 1e-12 < notional_pusd {
            return Err(InventoryError::InsufficientFreeBalance {
                need: notional_pusd,
                have,
            });
        }
        self.locked_pusd += notional_pusd;
        Ok(())
    }

    pub fn release(&mut self, notional_pusd: f64) {
        if notional_pusd <= 0.0 {
            return;
        }
        self.locked_pusd = (self.locked_pusd - notional_pusd).max(0.0);
    }

    /// Commit a filled BUY: locked decreases (if any) and free decreases.
    pub fn commit_spend(&mut self, notional_pusd: f64) -> Result<(), InventoryError> {
        if notional_pusd <= 0.0 {
            return Ok(());
        }
        // Remove from locked first (paper fills may not have reserved).
        let locked_removed = self.locked_pusd.min(notional_pusd);
        self.locked_pusd -= locked_removed;

        if self.free_pusd + 1e-12 < notional_pusd {
            return Err(InventoryError::InsufficientFreeBalance {
                need: notional_pusd,
                have: self.free_pusd,
            });
        }
        self.free_pusd -= notional_pusd;
        self.check_kill_switch()?;
        Ok(())
    }

    /// Add winnings that have resolved but are not yet redeemed (settlement gap).
    pub fn add_pending_redemption_value(&mut self, value_pusd: f64) -> Result<(), InventoryError> {
        if value_pusd <= 0.0 {
            return Ok(());
        }
        self.winning_value_pending_redemption_pusd += value_pusd;
        Ok(())
    }

    /// Complete redemption: pending winnings become free balance; realized PnL includes payout minus basis.
    pub fn complete_redemption(&mut self, value_pusd: f64, basis_pusd: f64) -> Result<(), InventoryError> {
        if value_pusd <= 0.0 {
            return Ok(());
        }
        self.winning_value_pending_redemption_pusd =
            (self.winning_value_pending_redemption_pusd - value_pusd).max(0.0);
        self.free_pusd += value_pusd;
        self.realized_pnl_pusd += value_pusd - basis_pusd;
        Ok(())
    }

    pub fn complete_redemption_by_condition_id(
        &mut self,
        condition_id: &str,
    ) -> Result<bool, InventoryError> {
        if let Some(pos) = self.pending_redemptions.iter().position(|r| {
            r.condition_id
                .as_deref()
                .is_some_and(|stored| condition_ids_equivalent(stored, condition_id))
        }) {
            let v = self.pending_redemptions[pos].value_pusd;
            let basis = self.pending_redemptions[pos].basis_pusd;
            self.complete_redemption(v, basis)?;
            self.pending_redemptions.remove(pos);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub fn mark_market_resolved(
        &mut self,
        slug: &str,
        resolved_side: Side,
        clock: &dyn Clock,
        redeem_after: Duration,
        condition_id: Option<String>,
        market_slug: Option<String>,
    ) -> Result<ResolutionSummary, InventoryError> {
        let lots_here: Vec<Lot> = self
            .held_lots
            .iter()
            .filter(|l| l.market_slug == slug)
            .cloned()
            .collect();

        let mut winner_shares = 0.0;
        let mut winner_basis = 0.0;
        let mut loser_basis = 0.0;
        let mut resolved_winner_lots = 0u32;
        let mut resolved_loser_lots = 0u32;

        for lot in &lots_here {
            if lot.side == resolved_side {
                winner_shares += lot.net_shares.max(0.0);
                winner_basis += lot.cost_basis_pusd;
                resolved_winner_lots = resolved_winner_lots.saturating_add(1);
            } else {
                loser_basis += lot.cost_basis_pusd;
                resolved_loser_lots = resolved_loser_lots.saturating_add(1);
            }
        }

        // Book loser PnL immediately (cash already left wallet at buy time).
        self.realized_pnl_pusd -= loser_basis;

        // Drop all lots for this market (winners were converted to pending redemption).
        self.held_lots.retain(|l| l.market_slug != slug);
        self.buy_counts.remove(slug);

        if winner_shares > 0.0 {
            self.add_pending_redemption_value(winner_shares)?;
            let mut pr = PendingRedemption::new(winner_shares, winner_basis, redeem_after);
            pr.condition_id = condition_id;
            pr.market_slug = market_slug.or_else(|| Some(slug.to_string()));
            pr.start_pending(clock);
            self.pending_redemptions.push(pr);
        }

        self.clear_pending_binance_resolution_for_slug(slug);

        let resolved_total_basis_pusd = winner_basis + loser_basis;
        let resolved_expected_net_pnl_pusd = winner_shares - winner_basis - loser_basis;

        Ok(ResolutionSummary {
            resolved_winner_lots,
            resolved_loser_lots,
            resolved_total_basis_pusd,
            resolved_expected_net_pnl_pusd,
        })
    }

    /// Advances the redemption state machine and returns the number of redemptions completed.
    pub fn tick_redemptions(&mut self, clock: &dyn Clock) -> Result<u32, InventoryError> {
        let mut redeemed = 0u32;
        let mut i = 0;
        while i < self.pending_redemptions.len() {
            let ready = self.pending_redemptions[i].is_redeem_ready(clock);
            if ready {
                let v = self.pending_redemptions[i].value_pusd;
                let basis = self.pending_redemptions[i].basis_pusd;
                self.complete_redemption(v, basis)?;
                self.pending_redemptions.remove(i);
                redeemed = redeemed.saturating_add(1);
            } else {
                i += 1;
            }
        }
        Ok(redeemed)
    }

    pub fn check_kill_switch(&self) -> Result<(), InventoryError> {
        let free = self.free_pusd;
        let pending = self.winning_value_pending_redemption_pusd;
        if free + pending <= 0.0 {
            return Err(InventoryError::KillSwitch { free, pending });
        }
        Ok(())
    }
}

#[cfg(test)]
mod condition_id_equiv_tests {
    use super::condition_ids_equivalent;

    #[test]
    fn matches_optional_0x_and_mixed_case() {
        assert!(condition_ids_equivalent(
            "0xAbCdEf0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
            "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
        ));
    }
}
