mod engine;
mod http_server;

use engine::engine::{Engine, EngineHandle};
use engine::balance::Asset;

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    // Initialize logging
    env_logger::init();

    println!("🚀 Starting trading engine and HTTP server...");

    // Create the engine and get a handle for sending requests
    let (engine, engine_handle) = Engine::new();

    // Clone the handle for the HTTP server
    let http_engine_handle = engine_handle.clone();

    // Spawn the engine in a separate OS thread (not tokio task)
    // The engine uses blocking mpsc channels, so it must run on a separate thread
    let _engine_thread = std::thread::spawn(move || {
        if let Err(e) = engine.run() {
            eprintln!("Engine error: {}", e);
        }
    });

    // Give the engine a moment to start
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    // Seed some initial data for testing
    println!("💰 Seeding initial test data...");
    if let Err(e) = engine_handle.deposit(1, Asset::Quote, 1000000).await {
        log::warn!("Failed to seed account 1: {:?}", e);
    }
    if let Err(e) = engine_handle.deposit(2, Asset::Base, 1000).await {
        log::warn!("Failed to seed account 2: {:?}", e);
    }

    println!("📊 System initialized!");
    println!("🔗 HTTP API available at: http://127.0.0.1:8080");
    println!("📋 Available endpoints:");
    println!("  GET  /health                    - Health check");
    println!("  GET  /api/balances             - Get account balances");
    println!("  POST /api/orders               - Place new order");
    println!("  DEL  /api/orders/{{order_id}}    - Cancel order");
    println!("  POST /api/deposit              - Deposit funds");
    println!("  POST /api/withdraw             - Withdraw funds");
    println!("  GET  /api/orderbook            - Get orderbook snapshot");
    println!("  WS   /ws/orderbook             - Real-time orderbook updates (TODO)");
    println!();
    println!("🔑 Test API Keys:");
    println!("  Account 1: Bearer test_key_1");
    println!("  Account 2: Bearer test_key_2");
    println!();
    println!("📝 Example requests:");
    println!("  curl -H 'Authorization: Bearer test_key_1' http://127.0.0.1:8080/api/balances");
    println!("  curl -X POST -H 'Content-Type: application/json' -H 'Authorization: Bearer test_key_1' \\");
    println!("       -d '{{\"order_type\":\"gtc\",\"side\":\"buy\",\"price\":100,\"quantity\":10}}' \\");
    println!("       http://127.0.0.1:8080/api/orders");
    println!("  curl -X POST -H 'Content-Type: application/json' -H 'Authorization: Bearer test_key_1' \\");
    println!("       -d '{{\"asset\":\"quote\",\"amount\":50000}}' \\");
    println!("       http://127.0.0.1:8080/api/deposit");
    println!();

    // Start the HTTP server (this will run indefinitely)
    http_server::start_http_server(http_engine_handle).await
}
