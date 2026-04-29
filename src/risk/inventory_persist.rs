use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use super::inventory::{InventoryTracker, Lot, PendingBinanceResolution, PendingRedemption};

#[derive(Debug, Serialize, Deserialize)]
pub struct PersistedInventory {
    pub version: u32,
    pub v1: Option<PersistedInventoryV1>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PersistedInventoryV1 {
    pub free_pusd: f64,
    pub locked_pusd: f64,
    pub winning_value_pending_redemption_pusd: f64,
    #[serde(default)]
    pub realized_pnl_pusd: f64,
    pub held_lots: Vec<Lot>,
    pub buy_counts: HashMap<String, u32>,
    pub pending_redemptions: Vec<PendingRedemption>,
    #[serde(default)]
    pub pending_binance_resolution: Vec<PendingBinanceResolution>,
}

fn unix_ts() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn ensure_parent_dir(path: &Path) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    Ok(())
}

fn atomic_write_bytes(path: &Path, bytes: &[u8]) -> io::Result<()> {
    ensure_parent_dir(path)?;
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    let tmp_name = format!(
        ".{}.tmp.{}",
        path.file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("paper_inventory"),
        unix_ts()
    );
    let tmp_path = dir.join(tmp_name);
    fs::write(&tmp_path, bytes)?;
    fs::rename(&tmp_path, path)?;
    Ok(())
}

fn backup_path(original: &Path, ts: u64) -> PathBuf {
    let name = original
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("paper_inventory_v1.json")
        .to_string();
    original.with_file_name(format!("{name}.bak.{ts}"))
}

fn backup_bad_file(path: &Path, reason: &str) {
    let ts = unix_ts();
    let bak = backup_path(path, ts);
    if let Err(e) = fs::rename(path, &bak) {
        eprintln!(
            "WARN: failed to rename bad paper inventory file {} to {} (reason: {}): {}",
            path.display(),
            bak.display(),
            reason,
            e
        );
        return;
    }
    eprintln!(
        "WARN: paper inventory file {} moved to {} (reason: {})",
        path.display(),
        bak.display(),
        reason
    );
}

pub fn inventory_to_persisted_v1(inv: &InventoryTracker) -> PersistedInventoryV1 {
    PersistedInventoryV1 {
        free_pusd: inv.free_balance(),
        locked_pusd: inv.locked_balance(),
        winning_value_pending_redemption_pusd: inv.winning_value_pending_redemption_pusd(),
        realized_pnl_pusd: inv.realized_pnl_pusd(),
        held_lots: inv.held_lots().to_vec(),
        buy_counts: inv.buy_counts().clone(),
        pending_redemptions: inv.pending_redemptions().to_vec(),
        pending_binance_resolution: inv.pending_binance_resolution().to_vec(),
    }
}

pub fn persisted_v1_to_inventory(p: PersistedInventoryV1) -> InventoryTracker {
    InventoryTracker::from_parts(
        p.free_pusd,
        p.locked_pusd,
        p.winning_value_pending_redemption_pusd,
        p.realized_pnl_pusd,
        p.held_lots,
        p.buy_counts,
        p.pending_redemptions,
        p.pending_binance_resolution,
    )
}

pub fn save_inventory_atomic(path: &Path, inv: &InventoryTracker) -> io::Result<()> {
    let payload = PersistedInventory {
        version: 2,
        v1: Some(inventory_to_persisted_v1(inv)),
    };
    let bytes = serde_json::to_vec_pretty(&payload)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    atomic_write_bytes(path, &bytes)
}

pub fn load_inventory_or_backup_and_fresh(path: &Path) -> Option<InventoryTracker> {
    let bytes = match fs::read(path) {
        Ok(b) => b,
        Err(e) => {
            if e.kind() != io::ErrorKind::NotFound {
                eprintln!("WARN: failed reading paper inventory {}: {}", path.display(), e);
            }
            return None;
        }
    };

    // First, try parse the structured payload.
    match serde_json::from_slice::<PersistedInventory>(&bytes) {
        Ok(p) => {
            if p.version != 1 && p.version != 2 {
                backup_bad_file(path, &format!("unsupported version={}", p.version));
                return None;
            }
            let Some(v1) = p.v1 else {
                backup_bad_file(path, "missing v1 section");
                return None;
            };
            let inv = persisted_v1_to_inventory(v1);
            // Migrate v1 -> v2 on disk (best-effort); never fail load for migration errors.
            if p.version == 1 {
                if let Err(e) = save_inventory_atomic(path, &inv) {
                    eprintln!(
                        "WARN: loaded paper inventory v1 but failed to rewrite as v2 at {}: {}",
                        path.display(),
                        e
                    );
                }
            }
            Some(inv)
        }
        Err(e) => {
            // Try to sniff a version for better diagnostics.
            let mut reason = format!("deserialize failed: {e}");
            if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                if let Some(ver) = v.get("version").and_then(|x| x.as_u64()) {
                    reason = format!("deserialize failed for version={ver}: {e}");
                }
            }
            backup_bad_file(path, &reason);
            None
        }
    }
}

