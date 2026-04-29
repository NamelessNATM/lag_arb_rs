//! EIP-712 signer for Polymarket L1 auth (ClobAuth), CLOB orders, and EIP-191 message signing.
//!
//! Used to sign the ClobAuth message for API key derivation via CLOB `POST /auth/derive-api-key`.

use alloy::primitives::{Address, B256, U256};
use alloy::signers::local::PrivateKeySigner;
use alloy::signers::Signer;
use alloy::sol;
use alloy::sol_types::{eip712_domain, Eip712Domain};
use thiserror::Error;

/// Fixed message text for ClobAuth (must match Python / Polymarket API).
const CLOB_AUTH_MESSAGE: &str = "This message attests that I control the given wallet";

#[derive(Debug, Error)]
pub enum SignerError {
    #[error("Invalid private key: {0}")]
    InvalidKey(String),
    #[error("Signing failed: {0}")]
    SigningError(String),
}

sol! {
    #[derive(Debug)]
    struct ClobAuth {
        address address;
        string timestamp;
        uint256 nonce;
        string message;
    }

    /// EIP-712 Order struct used by the Polymarket CTF Exchange (CLOB V2).
    ///
    /// This matches the V2 migration docs:
    /// - `taker`, `expiration`, `nonce`, `feeRateBps` removed from the signed struct
    /// - `timestamp`, `metadata`, `builder` added
    ///
    /// Note: `expiration` still exists in the REST `/order` body for GTC/GTD,
    /// but it is NOT part of the EIP-712 signed payload in V2.
    #[derive(Debug)]
    struct Order {
        uint256 salt;
        address maker;
        address signer;
        uint256 tokenId;
        uint256 makerAmount;
        uint256 takerAmount;
        uint8 side;
        uint8 signatureType;
        uint256 timestamp;
        bytes32 metadata;
        bytes32 builder;
    }
}

/// Signs Polymarket ClobAuth (L1) and optional EIP-191 messages.
/// Domain: ClobAuthDomain, version 1, chain_id 137 (Polygon).
pub struct OrderSigner {
    wallet: PrivateKeySigner,
    pub address: Address,
    domain: Eip712Domain,
}

/// Strongly-typed representation of the Polymarket CTF Exchange `Order` payload.
///
/// This mirrors the `Order` EIP-712 struct used by the official TypeScript clob-client.
#[derive(Debug, Clone)]
pub struct ExchangeOrder {
    pub salt: U256,
    pub maker: Address,
    pub signer: Address,
    pub token_id: U256,
    pub maker_amount: U256,
    pub taker_amount: U256,
    /// 0 = BUY, 1 = SELL (see Side enum in clob-client)
    pub side: u8,
    /// Signature type (0 = EOA, 1 = POLY_PROXY, 2 = POLY_GNOSIS_SAFE)
    pub signature_type: u8,
    /// Order creation time in milliseconds (used for uniqueness in CLOB V2).
    pub timestamp_ms: U256,
    /// Reserved bytes32 metadata (CLOB V2).
    pub metadata: B256,
    /// Integrator attribution (bytes32). Zero unless using a builder code.
    pub builder: B256,
}

impl OrderSigner {
    /// Create a signer from a hex-encoded private key (with or without `0x` prefix).
    pub fn new(private_key_hex: &str) -> Result<Self, SignerError> {
        let hex = private_key_hex.strip_prefix("0x").unwrap_or(private_key_hex);
        let key_str = format!("0x{hex}");
        let wallet = key_str
            .parse::<PrivateKeySigner>()
            .map_err(|e| SignerError::InvalidKey(format!("{e}")))?;
        let address = wallet.address();
        let domain = eip712_domain!(
            name: "ClobAuthDomain",
            version: "1",
            chain_id: 137,
        );
        Ok(Self {
            wallet,
            address,
            domain,
        })
    }

    /// Sign the ClobAuth EIP-712 message for L1 API key derivation.
    /// Returns the signature as a hex string (with `0x` prefix).
    pub async fn sign_auth_message(
        &self,
        timestamp: &str,
        nonce: u64,
    ) -> Result<String, SignerError> {
        let payload = ClobAuth {
            address: self.address,
            timestamp: timestamp.to_string(),
            nonce: alloy::primitives::U256::from(nonce),
            message: CLOB_AUTH_MESSAGE.to_string(),
        };
        let sig = self
            .wallet
            .sign_typed_data(&payload, &self.domain)
            .await
            .map_err(|e| SignerError::SigningError(e.to_string()))?;
        Ok(format!("0x{}", hex::encode(sig.as_bytes())))
    }

    /// Sign a plain text message (EIP-191 personal_sign).
    /// Returns the signature as a hex string (with `0x` prefix).
    pub async fn sign_message(&self, message: &str) -> Result<String, SignerError> {
        let sig = self
            .wallet
            .sign_message(message.as_bytes())
            .await
            .map_err(|e| SignerError::SigningError(e.to_string()))?;
        Ok(format!("0x{}", hex::encode(sig.as_bytes())))
    }

    /// Sign a CLOB `Order` struct for `POST /order` using the Exchange EIP-712 domain.
    ///
    /// The domain matches the official clob-client:
    /// - name: "Polymarket CTF Exchange"
    /// - version: "1"
    /// - chainId: provided `chain_id`
    /// - verifyingContract: provided `exchange_address`
    ///
    /// Returns the signature as a hex string (with `0x` prefix).
    pub async fn sign_order(
        &self,
        order: &ExchangeOrder,
        chain_id: u64,
        exchange_address: Address,
    ) -> Result<String, SignerError> {
        let domain = eip712_domain!(
            name: "Polymarket CTF Exchange",
            version: "2",
            chain_id: chain_id,
            verifying_contract: exchange_address,
        );

        let payload = Order {
            salt: order.salt,
            maker: order.maker,
            signer: order.signer,
            tokenId: order.token_id,
            makerAmount: order.maker_amount,
            takerAmount: order.taker_amount,
            side: order.side,
            signatureType: order.signature_type,
            timestamp: order.timestamp_ms,
            metadata: order.metadata,
            builder: order.builder,
        };

        let sig = self
            .wallet
            .sign_typed_data(&payload, &domain)
            .await
            .map_err(|e| SignerError::SigningError(e.to_string()))?;

        Ok(format!("0x{}", hex::encode(sig.as_bytes())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Known test key: 0x + 64 'a's. Address should be deterministic.
    const TEST_KEY_HEX: &str = "0x6161616161616161616161616161616161616161616161616161616161616161";

    #[tokio::test]
    async fn order_signer_new_accepts_hex_with_or_without_prefix() {
        let with_prefix = OrderSigner::new(TEST_KEY_HEX).expect("with 0x");
        let without = OrderSigner::new(&TEST_KEY_HEX[2..]).expect("without 0x");
        assert_eq!(with_prefix.address, without.address);
    }

    #[tokio::test]
    async fn order_signer_new_rejects_invalid_key() {
        assert!(OrderSigner::new("nothex").is_err());
        assert!(OrderSigner::new("0xab") // too short
            .is_err());
    }

    #[tokio::test]
    async fn sign_auth_message_returns_hex_signature() {
        let signer = OrderSigner::new(TEST_KEY_HEX).expect("valid key");
        let sig = signer
            .sign_auth_message("1234567890", 0)
            .await
            .expect("sign");
        assert!(sig.starts_with("0x"));
        assert_eq!(sig.len(), 2 + 65 * 2); // 0x + 130 hex chars
    }

    #[tokio::test]
    async fn sign_auth_message_is_deterministic() {
        let signer = OrderSigner::new(TEST_KEY_HEX).expect("valid key");
        let sig1 = signer
            .sign_auth_message("1234567890", 0)
            .await
            .expect("sign 1");
        let sig2 = signer
            .sign_auth_message("1234567890", 0)
            .await
            .expect("sign 2");
        assert_eq!(sig1, sig2, "same timestamp+nonce must yield same signature");
    }

    #[tokio::test]
    async fn sign_auth_message_signature_verifies_to_signer_address() {
        use alloy::primitives::Signature;
        use alloy::sol_types::SolStruct;

        let signer = OrderSigner::new(TEST_KEY_HEX).expect("valid key");
        let timestamp = "1234567890";
        let nonce = 0u64;
        let domain = eip712_domain!(
            name: "ClobAuthDomain",
            version: "1",
            chain_id: 137,
        );
        let payload = ClobAuth {
            address: signer.address,
            timestamp: timestamp.to_string(),
            nonce: alloy::primitives::U256::from(nonce),
            message: CLOB_AUTH_MESSAGE.to_string(),
        };
        let hash = payload.eip712_signing_hash(&domain);
        let sig_hex = signer
            .sign_auth_message(timestamp, nonce)
            .await
            .expect("sign");
        let sig_bytes = hex::decode(sig_hex.strip_prefix("0x").unwrap()).expect("hex decode");
        let sig = Signature::from_raw(&sig_bytes).expect("65 bytes");
        let recovered = sig
            .recover_address_from_prehash(&hash)
            .expect("recover");
        assert_eq!(recovered, signer.address);
    }

    #[tokio::test]
    async fn sign_message_returns_hex_signature() {
        let signer = OrderSigner::new(TEST_KEY_HEX).expect("valid key");
        let sig = signer.sign_message("hello").await.expect("sign");
        assert!(sig.starts_with("0x"));
        assert_eq!(sig.len(), 2 + 65 * 2);
    }

    #[tokio::test]
    async fn sign_order_signature_verifies_to_signer_address() {
        use alloy::primitives::Signature;
        use alloy::sol_types::SolStruct;

        let signer = OrderSigner::new(TEST_KEY_HEX).expect("valid key");

        // Example Exchange contract on Polygon mainnet; tests only care that it's a valid address.
        let exchange_address: Address =
            "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E".parse().expect("exchange address");

        let order = ExchangeOrder {
            salt: U256::from(1u64),
            maker: signer.address,
            signer: signer.address,
            token_id: U256::from(123u64),
            maker_amount: U256::from(1_000_000u64),
            taker_amount: U256::from(900_000u64),
            side: 0u8,
            signature_type: 0u8,
            timestamp_ms: U256::from(1_713_398_400_000u64),
            metadata: B256::ZERO,
            builder: B256::ZERO,
        };

        let sig_hex = signer
            .sign_order(&order, 137, exchange_address)
            .await
            .expect("sign");
        assert!(sig_hex.starts_with("0x"));
        assert_eq!(sig_hex.len(), 2 + 65 * 2);

        // Verify signature recovers the signer address.
        let domain = eip712_domain!(
            name: "Polymarket CTF Exchange",
            version: "2",
            chain_id: 137u64,
            verifying_contract: exchange_address,
        );

        let payload = Order {
            salt: order.salt,
            maker: order.maker,
            signer: order.signer,
            tokenId: order.token_id,
            makerAmount: order.maker_amount,
            takerAmount: order.taker_amount,
            side: order.side,
            signatureType: order.signature_type,
            timestamp: order.timestamp_ms,
            metadata: order.metadata,
            builder: order.builder,
        };

        let hash = payload.eip712_signing_hash(&domain);
        let sig_bytes = hex::decode(sig_hex.strip_prefix("0x").unwrap()).expect("hex decode");
        let sig = Signature::from_raw(&sig_bytes).expect("65 bytes");
        let recovered = sig
            .recover_address_from_prehash(&hash)
            .expect("recover");
        assert_eq!(recovered, signer.address);
    }
}
