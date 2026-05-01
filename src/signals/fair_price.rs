use statrs::distribution::{ContinuousCDF, Normal};

#[derive(Debug, Clone, Copy)]
pub struct FairPriceParams {
    /// Per-second BTC volatility, in bps / sqrt(second).
    pub sigma_bps_per_sqrt_s: f64,
    /// Per-second BTC drift, in bps / second.
    pub mu_bps_per_s: f64,
}

/// Fair probability that the market resolves Up for a 5m Up/Down window.
///
/// Model:
/// \(P(Up|d,τ)=Φ((d+μτ)/(σ√τ))\) where `d` is drift in bps and `τ` is seconds remaining.
///
/// Returns `None` when `tau_s <= 0.0`.
pub fn p_up(drift_bps: f64, tau_s: f64, p: FairPriceParams) -> Option<f64> {
    if !(tau_s > 0.0) {
        return None;
    }
    if !(p.sigma_bps_per_sqrt_s > 0.0) {
        return None;
    }

    let denom = p.sigma_bps_per_sqrt_s * tau_s.sqrt();
    if !(denom > 0.0) {
        return None;
    }

    let x = (drift_bps + p.mu_bps_per_s * tau_s) / denom;
    let n01 = Normal::new(0.0, 1.0).ok()?;
    let mut out = n01.cdf(x);
    if !out.is_finite() {
        return None;
    }
    if out < 0.0 {
        out = 0.0;
    } else if out > 1.0 {
        out = 1.0;
    }
    Some(out)
}

#[inline]
pub fn fair_price_up(drift_bps: f64, tau_s: f64, p: FairPriceParams) -> Option<f64> {
    p_up(drift_bps, tau_s, p)
}

/// Fair probability that the market resolves Down.
///
/// IMPORTANT: This uses the same `d` and `τ` as Up; **do NOT negate** `d`.
#[inline]
pub fn fair_price_down(drift_bps: f64, tau_s: f64, p: FairPriceParams) -> Option<f64> {
    fair_price_up(drift_bps, tau_s, p).map(|v| 1.0 - v)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Reference values computed from the Python calibration (scipy.stats.norm.cdf)
    // with sigma = 0.581 bps/sqrt(s), mu = 0.0 bps/s.
    // WMAE ~= 0.04741 on the 5m calibration set.
    const TOL: f64 = 1e-9;

    #[test]
    fn tau_le_zero_is_none() {
        let p = FairPriceParams {
            sigma_bps_per_sqrt_s: 0.581,
            mu_bps_per_s: 0.0,
        };
        assert!(p_up(0.0, 0.0, p).is_none());
        assert!(p_up(0.0, -1.0, p).is_none());
    }

    #[test]
    fn matches_python_reference() {
        let p = FairPriceParams {
            sigma_bps_per_sqrt_s: 0.581,
            mu_bps_per_s: 0.0,
        };
        assert!((p_up(3.0, 300.0, p).unwrap() - 0.6171924778).abs() < TOL);
        assert!((p_up(0.0, 300.0, p).unwrap() - 0.5000000000).abs() < TOL);
        assert!((p_up(5.0, 300.0, p).unwrap() - 0.6903557908).abs() < TOL);
        assert!((p_up(-3.0, 300.0, p).unwrap() - 0.3828075222).abs() < TOL);
        assert!((p_up(10.0, 120.0, p).unwrap() - 0.9419326452).abs() < TOL);
        assert!((p_up(1.0, 600.0, p).unwrap() - 0.5280092220).abs() < TOL);
    }

    #[test]
    fn symmetry_in_drift() {
        // With mu = 0, p_up(d) + p_up(-d) is exactly 1.0.
        let p = FairPriceParams {
            sigma_bps_per_sqrt_s: 0.581,
            mu_bps_per_s: 0.0,
        };
        let s = p_up(5.0, 300.0, p).unwrap() + p_up(-5.0, 300.0, p).unwrap();
        assert!((s - 1.0).abs() < 1e-9);
    }

    #[test]
    fn monotone_in_drift() {
        let p = FairPriceParams {
            sigma_bps_per_sqrt_s: 0.581,
            mu_bps_per_s: 0.0,
        };
        let tau = 300.0;
        let a = p_up(1.0, tau, p).unwrap();
        let b = p_up(2.0, tau, p).unwrap();
        let c = p_up(3.0, tau, p).unwrap();
        assert!(a < b && b < c);
    }
}

