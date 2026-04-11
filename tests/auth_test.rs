use lag_arb_rs::polymarket::signer::OrderSigner;

#[tokio::test]
async fn test_polymarket_l1_auth_handshake() {
    dotenvy::dotenv().ok();
    let private_key = std::env::var("POLY_PRIVATE_KEY").expect("Need PK");
    let signer = OrderSigner::new(&private_key).expect("invalid private key");

    // Use official Polymarket server time to avoid clock skew.
    let client = reqwest::Client::new();
    let time_response = client
        .get("https://clob.polymarket.com/time")
        .send()
        .await
        .expect("time request failed");
    let timestamp = time_response
        .text()
        .await
        .expect("time body")
        .trim()
        .to_string();

    let nonce = 0u64;

    // Generate the EIP-712 signature
    let signature = signer
        .sign_auth_message(&timestamp, nonce)
        .await
        .expect("sign auth message");

    // Attempt to hit the real Polymarket Auth endpoint
    let response = client
        .get("https://clob.polymarket.com/auth/derive-api-key")
        .header("POLY_ADDRESS", format!("{:#x}", signer.address))
        .header("POLY_SIGNATURE", signature)
        .header("POLY_TIMESTAMP", timestamp.clone())
        .header("POLY_NONCE", nonce.to_string())
        .send()
        .await
        .expect("request failed");

    println!("Status: {}", response.status());
    let body = response.text().await.expect("read body");
    println!("Response: {}", body);

    // If you get a 200 OK with "apiKey", "secret", "passphrase", Task 3 is 100% complete.
    assert!(body.contains("apiKey"));
}

