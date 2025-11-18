use actix_web::{web, App, HttpServer, HttpResponse};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

use crate::engine::engine::{EngineHandle, AccountId, Amount};
use crate::engine::balance::Asset;
use crate::engine::orderbook::{Order, Side, OrderType};

/// Shared state for the HTTP server
#[derive(Clone)]
pub struct AppState {
    pub engine: EngineHandle,
    pub api_keys: Arc<RwLock<HashMap<String, AccountId>>>, // API key -> Account ID mapping
}

/// Request/Response types for HTTP API

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OrderTypeApi {
    Market,
    Gtc, // Good Till Cancel
    Fok, // Fill or Kill
    Fak, // Fill and Kill
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SideApi {
    Buy,
    Sell,
}

#[derive(Deserialize)]
pub struct PlaceOrderRequest {
    pub order_type: OrderTypeApi,
    pub side: SideApi,
    pub price: Option<i64>, // None for market orders
    pub quantity: u64,
}

#[derive(Serialize)]
pub struct PlaceOrderResponse {
    pub order_id: Option<String>, // None for immediate orders
    pub fills: Vec<FillInfo>,
    pub status: String,
}

#[derive(Serialize)]
pub struct FillInfo {
    pub price: i64,
    pub quantity: u64,
    pub counterparty: u64,
}

#[derive(Deserialize)]
pub struct CancelOrderRequest {
    pub order_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AssetApi {
    Base,
    Quote,
}

#[derive(Deserialize)]
pub struct DepositRequest {
    pub asset: AssetApi,
    pub amount: u128,
}

#[derive(Deserialize)]
pub struct WithdrawRequest {
    pub asset: AssetApi,
    pub amount: u128,
}

#[derive(Serialize)]
pub struct BalancesResponse {
    pub base_available: u128,
    pub base_locked: u128,
    pub quote_available: u128,
    pub quote_locked: u128,
}

#[derive(Serialize)]
pub struct OrderbookResponse {
    pub bids: Vec<(i64, u64)>, // (price, quantity)
    pub asks: Vec<(i64, u64)>, // (price, quantity)
}

#[derive(Serialize)]
pub struct ApiResponse<T> {
    pub success: bool,
    pub data: Option<T>,
    pub error: Option<String>,
}

/// HTTP Handlers

/// Health check endpoint
async fn health_check() -> HttpResponse {
    HttpResponse::Ok().json(serde_json::json!({
        "status": "healthy",
        "timestamp": chrono::Utc::now().timestamp(),
        "version": env!("CARGO_PKG_VERSION")
    }))
}

/// Get account balances
#[actix_web::get("/api/balances")]
async fn get_balances(
    req: actix_web::HttpRequest,
    state: web::Data<AppState>,
) -> HttpResponse {
    let api_key = match extract_api_key(&req) {
        Ok(key) => key,
        Err(resp) => return resp,
    };

    let account_id = match authenticate_api_key(&state, &api_key).await {
        Ok(id) => id,
        Err(resp) => return resp,
    };

    match state.engine.get_balances(account_id).await {
        Ok(balances) => {
            let response = BalancesResponse {
                base_available: balances.base_available,
                base_locked: balances.base_locked,
                quote_available: balances.quote_available,
                quote_locked: balances.quote_locked,
            };
            HttpResponse::Ok().json(ApiResponse {
                success: true,
                data: Some(response),
                error: None,
            })
        }
        Err(e) => HttpResponse::InternalServerError().json(ApiResponse::<()> {
            success: false,
            data: None,
            error: Some(format!("Failed to get balances: {:?}", e)),
        })
    }
}

/// Place a new order
#[actix_web::post("/api/orders")]
async fn place_order(
    req: actix_web::HttpRequest,
    order_req: web::Json<PlaceOrderRequest>,
    state: web::Data<AppState>,
) -> HttpResponse {
    let api_key = match extract_api_key(&req) {
        Ok(key) => key,
        Err(resp) => return resp,
    };

    let account_id = match authenticate_api_key(&state, &api_key).await {
        Ok(id) => id,
        Err(resp) => return resp,
    };

    // Convert API enums to internal enums
    let order_type = match order_req.order_type {
        OrderTypeApi::Market => OrderType::Market,
        OrderTypeApi::Gtc => OrderType::GoodTillCancel,
        OrderTypeApi::Fok => OrderType::FillOrKill,
        OrderTypeApi::Fak => OrderType::FillAndKill,
    };

    let side = match order_req.side {
        SideApi::Buy => Side::Buy,
        SideApi::Sell => Side::Sell,
    };

    // Validate price for limit orders
    let price = match order_type {
        OrderType::Market => {
            if order_req.price.is_some() {
                return HttpResponse::BadRequest().json(ApiResponse::<()> {
                    success: false,
                    data: None,
                    error: Some("Market orders should not specify price".to_string()),
                });
            }
            0 // Dummy price for market orders
        }
        _ => {
            match order_req.price {
                Some(p) if p > 0 => p,
                _ => return HttpResponse::BadRequest().json(ApiResponse::<()> {
                    success: false,
                    data: None,
                    error: Some("Limit orders must specify positive price".to_string()),
                })
            }
        }
    };

    let order = Order {
        client_order_id: 0, // Will be set by engine
        account_id,
        side,
        order_type,
        price,
        qty: order_req.quantity,
        orig_qty: order_req.quantity,
        timestamp: 0, // Will be set by engine
    };

    match state.engine.place_order(account_id, order).await {
        Ok(result) => {
            let has_fills = !result.fills.is_empty();
            let fills: Vec<FillInfo> = result.fills.into_iter()
                .map(|f| FillInfo {
                    price: f.price,
                    quantity: f.qty,
                    counterparty: f.counterparty,
                })
                .collect();

            let response = PlaceOrderResponse {
                order_id: result.order_key.map(|k| format!("{:?}", k)),
                fills,
                status: if has_fills { "filled" } else { "pending" }.to_string(),
            };

            HttpResponse::Ok().json(ApiResponse {
                success: true,
                data: Some(response),
                error: None,
            })
        }
        Err(e) => HttpResponse::BadRequest().json(ApiResponse::<()> {
            success: false,
            data: None,
            error: Some(format!("Failed to place order: {:?}", e)),
        })
    }
}

/// Cancel an order
#[actix_web::delete("/api/orders/{order_id}")]
async fn cancel_order(
    req: actix_web::HttpRequest,
    path: web::Path<String>,
    state: web::Data<AppState>,
) -> HttpResponse {
    let api_key = match extract_api_key(&req) {
        Ok(key) => key,
        Err(resp) => return resp,
    };

    let _account_id = match authenticate_api_key(&state, &api_key).await {
        Ok(id) => id,
        Err(resp) => return resp,
    };

    let _order_id = path.into_inner();

    // TODO: Implement proper order key parsing and management
    // For now, return a clear error about the missing implementation
    HttpResponse::NotImplemented().json(ApiResponse::<()> {
        success: false,
        data: None,
        error: Some("Order cancellation requires proper order ID system implementation".to_string()),
    })
}

/// Deposit funds
#[actix_web::post("/api/deposit")]
async fn deposit_funds(
    req: actix_web::HttpRequest,
    deposit_req: web::Json<DepositRequest>,
    state: web::Data<AppState>,
) -> HttpResponse {
    let api_key = match extract_api_key(&req) {
        Ok(key) => key,
        Err(resp) => return resp,
    };

    let account_id = match authenticate_api_key(&state, &api_key).await {
        Ok(id) => id,
        Err(resp) => return resp,
    };

    let asset = match deposit_req.asset {
        AssetApi::Base => Asset::Base,
        AssetApi::Quote => Asset::Quote,
    };

    match state.engine.deposit(account_id, asset, deposit_req.amount).await {
        Ok(()) => HttpResponse::Ok().json(ApiResponse {
            success: true,
            data: Some(serde_json::json!({"message": "Deposit successful"})),
            error: None,
        }),
        Err(e) => HttpResponse::BadRequest().json(ApiResponse::<()> {
            success: false,
            data: None,
            error: Some(format!("Deposit failed: {:?}", e)),
        })
    }
}

/// Withdraw funds
#[actix_web::post("/api/withdraw")]
async fn withdraw_funds(
    req: actix_web::HttpRequest,
    withdraw_req: web::Json<WithdrawRequest>,
    state: web::Data<AppState>,
) -> HttpResponse {
    let api_key = match extract_api_key(&req) {
        Ok(key) => key,
        Err(resp) => return resp,
    };

    let account_id = match authenticate_api_key(&state, &api_key).await {
        Ok(id) => id,
        Err(resp) => return resp,
    };

    let asset = match withdraw_req.asset {
        AssetApi::Base => Asset::Base,
        AssetApi::Quote => Asset::Quote,
    };

    match state.engine.withdraw(account_id, asset, withdraw_req.amount).await {
        Ok(()) => HttpResponse::Ok().json(ApiResponse {
            success: true,
            data: Some(serde_json::json!({"message": "Withdrawal successful"})),
            error: None,
        }),
        Err(e) => HttpResponse::BadRequest().json(ApiResponse::<()> {
            success: false,
            data: None,
            error: Some(format!("Withdrawal failed: {:?}", e)),
        })
    }
}

/// Get orderbook snapshot
#[actix_web::get("/api/orderbook")]
async fn get_orderbook(state: web::Data<AppState>) -> HttpResponse {
    match state.engine.get_orderbook_snapshot().await {
        Ok(snapshot) => {
            let response = OrderbookResponse {
                bids: snapshot.bids,
                asks: snapshot.asks,
            };
            HttpResponse::Ok().json(ApiResponse {
                success: true,
                data: Some(response),
                error: None,
            })
        }
        Err(e) => HttpResponse::InternalServerError().json(ApiResponse::<()> {
            success: false,
            data: None,
            error: Some(format!("Failed to get orderbook: {:?}", e)),
        })
    }
}

/// WebSocket endpoint for real-time orderbook updates
#[actix_web::get("/ws/orderbook")]
async fn websocket_orderbook(
    _req: actix_web::HttpRequest,
    _stream: web::Payload,
    _state: web::Data<AppState>,
) -> HttpResponse {
    // For now, return a basic implementation note
    // A full WebSocket implementation would require:
    // 1. WebSocket actor that maintains connections
    // 2. Broadcasting orderbook changes to all clients
    // 3. Sending diffs instead of full snapshots for efficiency
    // 4. Connection management and reconnection handling
    HttpResponse::NotImplemented().json(ApiResponse::<()> {
        success: false,
        data: None,
        error: Some("WebSocket streaming requires full actor implementation for connection management and broadcasting".to_string()),
    })
}

/// Helper functions

fn extract_api_key(req: &actix_web::HttpRequest) -> Result<String, HttpResponse> {
    match req.headers().get("authorization") {
        Some(auth_header) => {
            match auth_header.to_str() {
                Ok(auth_str) => {
                    if auth_str.starts_with("Bearer ") {
                        Ok(auth_str[7..].to_string())
                    } else {
                        Err(HttpResponse::Unauthorized().json(ApiResponse::<()> {
                            success: false,
                            data: None,
                            error: Some("Invalid authorization format. Use: Bearer <api_key>".to_string()),
                        }))
                    }
                }
                Err(_) => Err(HttpResponse::BadRequest().json(ApiResponse::<()> {
                    success: false,
                    data: None,
                    error: Some("Invalid authorization header".to_string()),
                }))
            }
        }
        None => Err(HttpResponse::Unauthorized().json(ApiResponse::<()> {
            success: false,
            data: None,
            error: Some("Missing authorization header".to_string()),
        }))
    }
}

async fn authenticate_api_key(state: &AppState, api_key: &str) -> Result<AccountId, HttpResponse> {
    let api_keys = state.api_keys.read().await;
    match api_keys.get(api_key) {
        Some(&account_id) => Ok(account_id),
        None => Err(HttpResponse::Unauthorized().json(ApiResponse::<()> {
            success: false,
            data: None,
            error: Some("Invalid API key".to_string()),
        }))
    }
}

/// Create and configure the HTTP server
pub async fn start_http_server(engine: EngineHandle) -> std::io::Result<()> {
    // Initialize API keys (in production, load from database)
    let mut api_keys = HashMap::new();
    api_keys.insert("test_key_1".to_string(), 1 as AccountId);
    api_keys.insert("test_key_2".to_string(), 2 as AccountId);

    let app_state = AppState {
        engine,
        api_keys: Arc::new(RwLock::new(api_keys)),
    };

    println!("🚀 Starting HTTP server on http://127.0.0.1:8080");

    HttpServer::new(move || {
        App::new()
            .app_data(web::Data::new(app_state.clone()))
            .route("/health", web::get().to(health_check))
            .service(get_balances)
            .service(place_order)
            .service(cancel_order)
            .service(deposit_funds)
            .service(withdraw_funds)
            .service(get_orderbook)
            .service(websocket_orderbook)
    })
    .bind("127.0.0.1:8080")?
    .run()
    .await
}
