//! Share sizing for Polymarket CLOB: USDC → shares with fee deducted from spend.
//! Formula: fee = C × p × feeRate × (p × (1 - p))^exponent
//! Buy fees are deducted from the shares received.
//! Sell fees are deducted from the USDC proceeds.

/// Returns `(net_shares, fee_shares)` when spending `usdc` at Polymarket price `p`.
/// Fee is calculated in shares and deducted from the gross shares you would have received.
/// Both values are rounded to 4 decimals for CLOB compatibility.
#[inline]
pub fn usdc_to_shares(usdc: f64, price: f64) -> (f64, f64) {
    usdc_to_shares_with_params(usdc, price, 0.25, 2)
}

/// Same as `usdc_to_shares` but with configurable fee_rate and exponent.
pub fn usdc_to_shares_with_params(
    usdc: f64,
    price: f64,
    fee_rate: f64,
    exponent: i32,
) -> (f64, f64) {
    if usdc <= 0.0 || price <= 0.0 || price >= 1.0 {
        return (0.0, 0.0);
    }

    // 1. Calculate Gross Shares (What you get before the fee)
    let gross_shares = usdc / price;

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

/// Net USDC received when selling `shares` at Polymarket price `p` after taker fee.
/// Returns `(net_usdc, fee_usdc)` where fee is rounded to 4 decimals.
/// fee = shares × p × fee_rate × (p×(1-p))^exponent
#[inline]
pub fn sell_net_proceeds(shares: f64, price: f64) -> (f64, f64) {
    sell_net_proceeds_with_params(shares, price, 0.25, 2)
}

pub fn sell_net_proceeds_with_params(
    shares: f64,
    price: f64,
    fee_rate: f64,
    exponent: i32,
) -> (f64, f64) {
    if shares <= 0.0 || price <= 0.0 || price >= 1.0 {
        return (0.0, 0.0);
    }

    // 1. Calculate Gross USDC
    let gross_usdc = shares * price;

    // 2. Calculate the Fee in USDC (Polymarket Docs Formula)
    let p_term = price * (1.0 - price);
    let fee_in_usdc = shares * price * fee_rate * p_term.powi(exponent);

    // 3. Round the fee to 4 decimal places explicitly
    let rounded_fee = (fee_in_usdc * 10_000.0).round() / 10_000.0;

    // 4. Return net USDC (not rounded further; logs/formatting handle precision)
    let net_usdc = (gross_usdc - rounded_fee).max(0.0);

    (net_usdc, rounded_fee)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usdc_to_shares_zero_inputs() {
        let (net, fee) = usdc_to_shares(0.0, 0.5);
        assert_eq!(net, 0.0);
        assert_eq!(fee, 0.0);
    }

    #[test]
    fn usdc_to_shares_basic_behavior() {
        let (net, fee) = usdc_to_shares(5.0, 0.5);
        assert!(net > 0.0);
        assert!(fee > 0.0);
        assert!(net < 5.0 / 0.5); // net < gross shares
    }

    #[test]
    fn sell_net_proceeds_zero_inputs() {
        let (net, fee) = sell_net_proceeds(0.0, 0.5);
        assert_eq!(net, 0.0);
        assert_eq!(fee, 0.0);
    }

    #[test]
    fn sell_net_proceeds_basic_behavior() {
        let (net, fee) = sell_net_proceeds(10.0, 0.5);
        let gross = 10.0 * 0.5;
        assert!(fee > 0.0);
        assert!(net < gross);
        assert!((net + fee) <= gross + 1e-6);
    }
}
