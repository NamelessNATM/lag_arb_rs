//! Share sizing for Polymarket CLOB: collateral (pUSD) → shares with fee deducted from spend.
//!
//! Current defaults match **Crypto** category per Polymarket docs (`fee = C × feeRate × p × (1-p)`
//! with fee taken from shares on BUY).
//! Formula implementation: `fee_shares = gross_shares × p × feeRate × (p × (1-p))^exponent`
//! with `feeRate = 0.072`, `exponent = 1` for Crypto.
//!
//! TODO: plumb per-market `(feeRate, exponent)` from `getClobMarketInfo` / market metadata when
//! trading outside Crypto-only universes.
//!
//! Sell math helpers were removed in Phase 1 cleanup.

/// Returns `(net_shares, fee_shares)` when spending `collateral` at Polymarket price `p`.
/// Fee is calculated in shares and deducted from the gross shares you would have received.
/// Both values are rounded to 4 decimals for CLOB compatibility.
#[inline]
pub fn collateral_to_shares(collateral: f64, price: f64) -> (f64, f64) {
    collateral_to_shares_with_params(collateral, price, 0.072, 1)
}

/// Backwards-compatible alias for older strategy/tooling code.
#[inline]
pub fn usdc_to_shares(usdc: f64, price: f64) -> (f64, f64) {
    collateral_to_shares(usdc, price)
}

/// Same as `collateral_to_shares` but with configurable fee_rate and exponent.
pub fn collateral_to_shares_with_params(
    collateral: f64,
    price: f64,
    fee_rate: f64,
    exponent: i32,
) -> (f64, f64) {
    if collateral <= 0.0 || price <= 0.0 || price >= 1.0 {
        return (0.0, 0.0);
    }

    // 1. Calculate Gross Shares (What you get before the fee)
    let gross_shares = collateral / price;

    // 2. Calculate the Fee in Shares (Polymarket Docs Formula)
    let p_term = price * (1.0 - price);
    let fee_in_shares = gross_shares * price * fee_rate * p_term.powi(exponent);

    // 3. Round the fee to 4 decimal places explicitly
    let rounded_fee = (fee_in_shares * 10_000.0).round() / 10_000.0;

    // 4. Deduct the rounded fee from the gross shares
    let net_shares = gross_shares - rounded_fee;
    let net_shares_rounded = (net_shares * 10_000.0).round() / 10_000.0;

    (net_shares_rounded, rounded_fee)
}

/// Backwards-compatible alias for older strategy/tooling code.
pub fn usdc_to_shares_with_params(usdc: f64, price: f64, fee_rate: f64, exponent: i32) -> (f64, f64) {
    collateral_to_shares_with_params(usdc, price, fee_rate, exponent)
}

/// Closed-form estimate of collateral needed to reach a target **net** share count
/// at a given price using the default crypto fee model, with a small 4dp rounding pad.
///
/// Returns `None` for invalid inputs or unstable denominator.
pub fn required_collateral_for_target_net_shares(target_net_shares: f64, price: f64) -> Option<f64> {
    if !(target_net_shares > 0.0) || !(price > 0.0 && price < 1.0) {
        return None;
    }

    // net ~= C * (1/p - fee_rate * p * (1-p)); solve C = target / coeff.
    let fee_rate = 0.072_f64;
    let coeff = (1.0 / price) - fee_rate * price * (1.0 - price);
    if !(coeff.is_finite() && coeff > 0.0) {
        return None;
    }

    // Round up to 4dp and nudge by 1 tick until rounded net_shares clears the target.
    let mut collateral = ((target_net_shares / coeff) * 10_000.0).ceil() / 10_000.0;
    for _ in 0..8 {
        let (net, _) = collateral_to_shares(collateral, price);
        if net + 1e-9 >= target_net_shares {
            return Some(collateral);
        }
        collateral += 0.0001;
    }

    Some(collateral)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collateral_to_shares_zero_inputs() {
        let (net, fee) = collateral_to_shares(0.0, 0.5);
        assert_eq!(net, 0.0);
        assert_eq!(fee, 0.0);
    }

    #[test]
    fn crypto_fee_at_50_cents_pinned() {
        // notional=$4, p=$0.50: gross = 8; fee = 8 * 0.5 * 0.072 * 0.25 = 0.072
        let (net, fee) = collateral_to_shares(4.0, 0.5);
        assert!((fee - 0.0720).abs() < 1e-9, "fee_shares={fee}");
        assert!((net - 7.9280).abs() < 1e-9, "net_shares={net}");
    }

    #[test]
    fn crypto_fee_at_30_cents_pinned_asymmetric() {
        // notional=$4, p=$0.30: gross = 4/0.3; fee rounds to 0.0605 shares at 4dp
        let (net, fee) = collateral_to_shares(4.0, 0.3);
        assert!((fee - 0.0605).abs() < 1e-9, "fee_shares={fee}");
        assert!((net - 13.2728).abs() < 1e-9, "net_shares={net}");
    }

    #[test]
    fn required_collateral_clears_target_net_shares() {
        let need = required_collateral_for_target_net_shares(5.0, 0.6).expect("formula should solve");
        let (net, _) = collateral_to_shares(need, 0.6);
        assert!(net + 1e-9 >= 5.0, "need={need} net={net}");
    }

    #[test]
    fn required_collateral_rejects_bad_inputs() {
        assert!(required_collateral_for_target_net_shares(0.0, 0.6).is_none());
        assert!(required_collateral_for_target_net_shares(5.0, 1.0).is_none());
    }

}
