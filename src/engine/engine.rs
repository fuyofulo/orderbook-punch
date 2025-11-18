use std::sync::mpsc::{self, Receiver, Sender};
use std::cell::RefCell;
use std::collections::VecDeque;
use tokio::sync::oneshot;
use crate::engine::{orderbook, balance};
use balance::Asset;

// Event collector that captures WalEvents from the orderbook
#[derive(Clone)]
pub struct EventCollector {
    events: RefCell<VecDeque<orderbook::WalEvent>>,
}

impl EventCollector {
    fn new() -> Self {
        Self {
            events: RefCell::new(VecDeque::new()),
        }
    }

    fn take_events(&self) -> VecDeque<orderbook::WalEvent> {
        self.events.borrow_mut().drain(..).collect()
    }
}

impl orderbook::WalSink for EventCollector {
    fn push(&self, event: orderbook::WalEvent) {
        self.events.borrow_mut().push_back(event);
    }
}

pub type AccountId = balance::AccountId;
pub type Price = orderbook::Price;
pub type Qty = orderbook::Qty;
pub type Amount = balance::Amount;

/// Engine request types
#[derive(Debug)]
pub enum Request {
    // Order operations
    PlaceOrder {
        account_id: AccountId,
        order: orderbook::Order,
        response: oneshot::Sender<Result<PlaceOrderResponse, EngineError>>,
    },

    CancelOrder {
        account_id: AccountId,
        order_key: orderbook::OrderKey,
        response: oneshot::Sender<Result<(), EngineError>>,
    },

    // Balance operations
    Deposit {
        account_id: AccountId,
        asset: Asset,
        amount: Amount,
        response: oneshot::Sender<Result<(), EngineError>>,
    },

    Withdraw {
        account_id: AccountId,
        asset: Asset,
        amount: Amount,
        response: oneshot::Sender<Result<(), EngineError>>,
    },

    // Query operations
    GetBalances {
        account_id: AccountId,
        response: oneshot::Sender<Result<BalancesResponse, EngineError>>,
    },

    GetOrderbookSnapshot {
        response: oneshot::Sender<Result<OrderbookSnapshot, EngineError>>,
    },
}

/// Response types
#[derive(Debug, Clone)]
pub struct PlaceOrderResponse {
    pub order_key: Option<orderbook::OrderKey>, // None for market/FOK/FAK orders that don't rest
    pub fills: Vec<Fill>, // Any immediate fills
}

#[derive(Debug, Clone)]
pub struct Fill {
    pub price: Price,
    pub qty: Qty,
    pub counterparty: AccountId,
}

#[derive(Debug, Clone)]
pub struct BalancesResponse {
    pub base_available: Amount,
    pub base_locked: Amount,
    pub quote_available: Amount,
    pub quote_locked: Amount,
}

#[derive(Debug, Clone)]
pub struct OrderbookSnapshot {
    pub bids: Vec<(Price, Qty)>, // (price, total_qty) sorted descending
    pub asks: Vec<(Price, Qty)>, // (price, total_qty) sorted ascending
}

/// Engine error types
#[derive(Debug, Clone)]
pub enum EngineError {
    InsufficientBalance(String),
    InvalidOrder(String),
    OrderNotFound,
    AccountNotFound,
    InternalError(String),
}

impl std::fmt::Display for EngineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EngineError::InsufficientBalance(msg) => write!(f, "Insufficient balance: {}", msg),
            EngineError::InvalidOrder(msg) => write!(f, "Invalid order: {}", msg),
            EngineError::OrderNotFound => write!(f, "Order not found"),
            EngineError::AccountNotFound => write!(f, "Account not found"),
            EngineError::InternalError(msg) => write!(f, "Internal error: {}", msg),
        }
    }
}

impl std::error::Error for EngineError {}

/// Main trading engine
pub struct Engine {
    orderbook: orderbook::Orderbook<EventCollector>,
    balances: balance::BalanceManager,
    event_sink: EventCollector,
    request_rx: Receiver<Request>,
    _request_tx: Sender<Request>, // Keep a copy for cloning
}

impl Engine {
    pub fn new() -> (Self, EngineHandle) {
        let event_sink = EventCollector::new();
        let orderbook = orderbook::Orderbook::new(event_sink.clone());
        let balances = balance::BalanceManager::new();

        let (request_tx, request_rx) = mpsc::channel();

        let engine = Self {
            orderbook,
            balances,
            event_sink,
            request_rx,
            _request_tx: request_tx.clone(),
        };

        let handle = EngineHandle { request_tx };

        (engine, handle)
    }

    pub fn run(mut self) -> Result<(), Box<dyn std::error::Error>> {
        println!("Trading engine started");

        while let Ok(request) = self.request_rx.recv() {
            match request {
                Request::PlaceOrder { account_id, order, response } => {
                    let result = self.handle_place_order(account_id, order);
                    let _ = response.send(result);
                }

                Request::CancelOrder { account_id, order_key, response } => {
                    let result = self.handle_cancel_order(account_id, order_key);
                    let _ = response.send(result);
                }

                Request::Deposit { account_id, asset, amount, response } => {
                    let result = self.handle_deposit(account_id, asset, amount);
                    let _ = response.send(result);
                }

                Request::Withdraw { account_id, asset, amount, response } => {
                    let result = self.handle_withdraw(account_id, asset, amount);
                    let _ = response.send(result);
                }

                Request::GetBalances { account_id, response } => {
                    let result = self.handle_get_balances(account_id);
                    let _ = response.send(result);
                }

                Request::GetOrderbookSnapshot { response } => {
                    let result = self.handle_get_orderbook_snapshot();
                    let _ = response.send(result);
                }
            }
        }

        println!("Trading engine stopped");
        Ok(())
    }

    fn handle_place_order(&mut self, account_id: AccountId, order: orderbook::Order) -> Result<PlaceOrderResponse, EngineError> {
        // Validate account exists and has sufficient balance
        self.balances.ensure_account(account_id);

        // Calculate required lock amount based on order type and side
        let lock_amount = match (&order.order_type, order.side) {
            (orderbook::OrderType::Market, orderbook::Side::Buy) => {
                // For market buy, we can't know the cost upfront
                // In practice, you'd set a maximum cost limit
                return Err(EngineError::InvalidOrder("Market buy orders require cost limit".to_string()));
            }
            (orderbook::OrderType::Market, orderbook::Side::Sell) => {
                // Lock the base amount being sold
                order.qty as Amount
            }
            (_, orderbook::Side::Buy) => {
                // For limit orders: lock price * qty in quote
                if order.price >= 0 {
                    (order.price as Amount).saturating_mul(order.qty as Amount)
                } else {
                    return Err(EngineError::InvalidOrder("Negative price not allowed".to_string()));
                }
            }
            (_, orderbook::Side::Sell) => {
                // For limit/sell orders: lock qty in base
                order.qty as Amount
            }
        };

        // Lock the required funds
        let lock_result = match order.side {
            orderbook::Side::Buy => self.balances.lock_quote(account_id, lock_amount),
            orderbook::Side::Sell => self.balances.lock_base(account_id, lock_amount),
        };

        if let Err(msg) = lock_result {
            return Err(EngineError::InsufficientBalance(msg.to_string()));
        }

        // Call the orderbook - this will emit WalEvents to our sink
        self.orderbook.insert_order(order);

        // Drain the events from the sink and process them
        let events = self.event_sink.take_events();

        // Process events to settle balances and find fills
        let mut fills = Vec::new();
        let mut resting_key = None; // Key for GTC orders

        for event in events {
            match event {
                orderbook::WalEvent::NewOrder { key, .. } => {
                    if key.is_some() {
                        resting_key = key;
                    }
                }
                orderbook::WalEvent::Trade { maker, taker, price, qty, .. } => {
                    // Get maker account ID from the orderbook
                    let maker_account = self.orderbook.orders.get(maker)
                        .ok_or_else(|| EngineError::InternalError("Maker order not found".to_string()))?
                        .order.account_id;

                    // Determine buyer and seller based on maker's side
                    let maker_side = self.orderbook.orders.get(maker)
                        .ok_or_else(|| EngineError::InternalError("Maker order not found".to_string()))?
                        .order.side;

                    let (buyer, seller) = match maker_side {
                        orderbook::Side::Buy => (maker_account, account_id), // Maker was buying, we were selling
                        orderbook::Side::Sell => (account_id, maker_account), // Maker was selling, we were buying
                    };

                    // Settle the trade in the balance manager
                    self.balances.settle_trade(buyer, seller, qty, price)
                        .map_err(|e| EngineError::InternalError(e.to_string()))?;

                    // Add to our response
                    fills.push(Fill {
                        price,
                        qty,
                        counterparty: maker_account,
                    });
                }
                orderbook::WalEvent::CancelOrder { key, side, price, remaining_qty, .. } => {
                    // A resting order was filled and removed - unlock remaining funds
                    // We need to unlock the remaining locked amount
                    let unlock_amount = if remaining_qty > 0 {
                        match side {
                            orderbook::Side::Buy => {
                                // For buy orders, unlock remaining quote: remaining_qty * price
                                if price >= 0 {
                                    (price as Amount).saturating_mul(remaining_qty as Amount)
                                } else {
                                    0
                                }
                            }
                            orderbook::Side::Sell => {
                                // For sell orders, unlock remaining base: remaining_qty
                                remaining_qty as Amount
                            }
                        }
                    } else {
                        0 // Fully filled, no unlock needed
                    };

                    if unlock_amount > 0 {
                        // Find which account this order belonged to
                        // For now, we'll assume it's not our account (simplified)
                        // In a real implementation, you'd track this properly
                        let _ = match side {
                            orderbook::Side::Buy => self.balances.unlock_quote(account_id, unlock_amount),
                            orderbook::Side::Sell => self.balances.unlock_base(account_id, unlock_amount),
                        };
                    }
                }
            }
        }

        Ok(PlaceOrderResponse {
            order_key: resting_key,
            fills,
        })
    }

    fn handle_cancel_order(&mut self, account_id: AccountId, order_key: orderbook::OrderKey) -> Result<(), EngineError> {
        // Check if order exists and belongs to this account
        let entry = match self.orderbook.orders.get(order_key) {
            Some(entry) if entry.order.account_id == account_id => entry.clone(),
            Some(_) => return Err(EngineError::InvalidOrder("Order belongs to different account".to_string())),
            None => return Err(EngineError::OrderNotFound),
        };

        // Cancel the order - this will emit a WalEvent
        let cancelled_entry = self.orderbook.cancel_order(order_key);

        // Process the cancel event to unlock funds
        if let Some(entry) = cancelled_entry {
            let events = self.event_sink.take_events();
            for event in events {
                match event {
                    orderbook::WalEvent::CancelOrder { side, price, remaining_qty, .. } => {
                        // Unlock the remaining funds
                        let unlock_amount = match side {
                            orderbook::Side::Buy => {
                                // For buy orders, unlock remaining quote: remaining_qty * price
                                if price >= 0 {
                                    (price as Amount).saturating_mul(remaining_qty as Amount)
                                } else {
                                    0
                                }
                            }
                            orderbook::Side::Sell => {
                                // For sell orders, unlock remaining base: remaining_qty
                                remaining_qty as Amount
                            }
                        };

                        if unlock_amount > 0 {
                            let _ = match side {
                                orderbook::Side::Buy => self.balances.unlock_quote(account_id, unlock_amount),
                                orderbook::Side::Sell => self.balances.unlock_base(account_id, unlock_amount),
                            };
                        }
                    }
                    _ => {} // Ignore other events during cancellation
                }
            }
        }

        Ok(())
    }

    fn handle_deposit(&mut self, account_id: AccountId, asset: Asset, amount: Amount) -> Result<(), EngineError> {
        self.balances.deposit(account_id, asset, amount)
            .map_err(|msg| EngineError::InternalError(msg.to_string()))
    }

    fn handle_withdraw(&mut self, account_id: AccountId, asset: Asset, amount: Amount) -> Result<(), EngineError> {
        self.balances.withdraw(account_id, asset, amount)
            .map_err(|msg| EngineError::InsufficientBalance(msg.to_string()))
    }

    fn handle_get_balances(&self, account_id: AccountId) -> Result<BalancesResponse, EngineError> {
        let balances = self.balances.get_balances(account_id)
            .ok_or(EngineError::AccountNotFound)?;

        Ok(BalancesResponse {
            base_available: balances.base.available,
            base_locked: balances.base.locked,
            quote_available: balances.quote.available,
            quote_locked: balances.quote.locked,
        })
    }

    fn handle_get_orderbook_snapshot(&self) -> Result<OrderbookSnapshot, EngineError> {
        let (bids, asks) = self.orderbook.get_snapshot();
        Ok(OrderbookSnapshot { bids, asks })
    }
}

/// Handle for sending requests to the engine
#[derive(Clone)]
pub struct EngineHandle {
    request_tx: Sender<Request>,
}

impl EngineHandle {
    pub async fn place_order(&self, account_id: AccountId, order: orderbook::Order) -> Result<PlaceOrderResponse, EngineError> {
        let (response_tx, response_rx) = oneshot::channel();

        self.request_tx.send(Request::PlaceOrder {
            account_id,
            order,
            response: response_tx,
        }).map_err(|_| EngineError::InternalError("Engine channel closed".to_string()))?;

        response_rx.await
            .map_err(|_| EngineError::InternalError("Engine response channel closed".to_string()))?
    }

    pub async fn cancel_order(&self, account_id: AccountId, order_key: orderbook::OrderKey) -> Result<(), EngineError> {
        let (response_tx, response_rx) = oneshot::channel();

        self.request_tx.send(Request::CancelOrder {
            account_id,
            order_key,
            response: response_tx,
        }).map_err(|_| EngineError::InternalError("Engine channel closed".to_string()))?;

        response_rx.await
            .map_err(|_| EngineError::InternalError("Engine response channel closed".to_string()))?
    }

    pub async fn deposit(&self, account_id: AccountId, asset: Asset, amount: Amount) -> Result<(), EngineError> {
        let (response_tx, response_rx) = oneshot::channel();

        self.request_tx.send(Request::Deposit {
            account_id,
            asset,
            amount,
            response: response_tx,
        }).map_err(|_| EngineError::InternalError("Engine channel closed".to_string()))?;

        response_rx.await
            .map_err(|_| EngineError::InternalError("Engine response channel closed".to_string()))?
    }

    pub async fn withdraw(&self, account_id: AccountId, asset: Asset, amount: Amount) -> Result<(), EngineError> {
        let (response_tx, response_rx) = oneshot::channel();

        self.request_tx.send(Request::Withdraw {
            account_id,
            asset,
            amount,
            response: response_tx,
        }).map_err(|_| EngineError::InternalError("Engine channel closed".to_string()))?;

        response_rx.await
            .map_err(|_| EngineError::InternalError("Engine response channel closed".to_string()))?
    }

    pub async fn get_balances(&self, account_id: AccountId) -> Result<BalancesResponse, EngineError> {
        let (response_tx, response_rx) = oneshot::channel();

        self.request_tx.send(Request::GetBalances {
            account_id,
            response: response_tx,
        }).map_err(|_| EngineError::InternalError("Engine channel closed".to_string()))?;

        response_rx.await
            .map_err(|_| EngineError::InternalError("Engine response channel closed".to_string()))?
    }

    pub async fn get_orderbook_snapshot(&self) -> Result<OrderbookSnapshot, EngineError> {
        let (response_tx, response_rx) = oneshot::channel();

        self.request_tx.send(Request::GetOrderbookSnapshot {
            response: response_tx,
        }).map_err(|_| EngineError::InternalError("Engine channel closed".to_string()))?;

        response_rx.await
            .map_err(|_| EngineError::InternalError("Engine response channel closed".to_string()))?
    }
}
