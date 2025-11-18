use slotmap::{new_key_type, SlotMap};
use std::collections::{BTreeMap, HashMap};

new_key_type! { pub struct OrderKey; }

pub type Price = i64;
pub type Qty = u64;
pub type Timestamp = u64;
pub type Sequence = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderType {
    Market,          // Execute immediately at any price
    GoodTillCancel,  // Resting limit order until filled or cancelled
    FillOrKill,      // Must fill completely immediately or reject
    FillAndKill,     // Fill as much as possible immediately, cancel remainder
}

#[derive(Debug, Clone)]
pub struct Order {
    pub client_order_id: u64,
    pub account_id: u64,
    pub side: Side,
    pub order_type: OrderType,
    pub price: Price,
    pub qty: Qty,       // remaining qty
    pub orig_qty: Qty,  // original requested qty
    pub timestamp: Timestamp,
}

#[derive(Debug, Clone)]
pub struct OrderEntry {
    pub order: Order,
    pub price: Price,
    pub side: Side,
}

/// Fast PriceLevel: arena-allocated doubly-linked list for O(1) operations
#[derive(Debug, Clone)]
pub struct OrderNode {
    key: OrderKey,
    prev: Option<usize>,
    next: Option<usize>,
}

#[derive(Debug, Clone)]
pub struct PriceLevel {
    nodes: Vec<OrderNode>,                    // Arena allocation
    free_nodes: Vec<usize>,                   // Free node indices
    head: Option<usize>,                      // First order in queue
    tail: Option<usize>,                      // Last order in queue
    key_to_node: HashMap<OrderKey, usize>,   // Key -> node index
    pub total_qty: Qty,
    pub order_count: u64,
}

impl PriceLevel {
    pub fn new() -> Self {
        Self {
            nodes: Vec::new(),
            free_nodes: Vec::new(),
            head: None,
            tail: None,
            key_to_node: HashMap::new(),
            total_qty: 0,
            order_count: 0,
        }
    }

    /// Push a new order to the back of the queue (FIFO)
    pub fn push_order(&mut self, key: OrderKey) {
        let node_idx = if let Some(idx) = self.free_nodes.pop() {
            self.nodes[idx] = OrderNode { key, prev: self.tail, next: None };
            idx
        } else {
            self.nodes.push(OrderNode { key, prev: self.tail, next: None });
            self.nodes.len() - 1
        };

        self.key_to_node.insert(key, node_idx);

        // Link to tail
        if let Some(tail_idx) = self.tail {
            self.nodes[tail_idx].next = Some(node_idx);
        } else {
            self.head = Some(node_idx);
        }
        self.tail = Some(node_idx);
        self.order_count += 1;
    }

    /// Remove an arbitrary order (for cancellations) - O(1)
    pub fn remove_order(&mut self, key: OrderKey) {
        if let Some(node_idx) = self.key_to_node.remove(&key) {
            // Copy the node values before mutating
            let prev_idx = self.nodes[node_idx].prev;
            let next_idx = self.nodes[node_idx].next;

            // Unlink from list
            if let Some(prev_idx) = prev_idx {
                self.nodes[prev_idx].next = next_idx;
            } else {
                self.head = next_idx;
            }

            if let Some(next_idx) = next_idx {
                self.nodes[next_idx].prev = prev_idx;
            } else {
                self.tail = prev_idx;
            }

            self.free_nodes.push(node_idx);
            self.order_count -= 1;
        }
    }

    /// Get the front order without removing it
    pub fn peek_front(&self) -> Option<OrderKey> {
        self.head.map(|idx| self.nodes[idx].key)
    }

    /// Remove and return the front order (FIFO)
    pub fn pop_front(&mut self) -> Option<OrderKey> {
        self.head.map(|head_idx| {
            let key = self.nodes[head_idx].key;
            self.remove_order(key);
            key
        })
    }

    pub fn is_empty(&self) -> bool {
        self.order_count == 0
    }

    /// Get all keys for debugging (not used in hot path)
    pub fn keys(&self) -> Vec<OrderKey> {
        let mut keys = Vec::new();
        let mut current = self.head;
        while let Some(idx) = current {
            keys.push(self.nodes[idx].key);
            current = self.nodes[idx].next;
        }
        keys
    }
}

#[derive(Debug, Clone)]
pub enum WalEvent {
    NewOrder { seq: Sequence, key: Option<OrderKey>, order: Order },
    CancelOrder { seq: Sequence, key: OrderKey, side: Side, price: Price, remaining_qty: Qty },
    Trade {
        seq: Sequence,
        maker: OrderKey,
        taker: Option<OrderKey>,
        price: Price,
        qty: Qty,
    },
}

/// WAL sink abstraction - implement with crossbeam/IO/etc.
pub trait WalSink {
    fn push(&self, event: WalEvent);
}

/// Top-level orderbook. W is the WAL sink implementation.
pub struct Orderbook<W: WalSink> {
    pub orders: SlotMap<OrderKey, OrderEntry>, // stable handle -> entry

    pub bids: BTreeMap<Price, PriceLevel>, // buy side, sorted ascending; best bid = last key
    pub asks: BTreeMap<Price, PriceLevel>, // sell side, sorted ascending; best ask = first key

    pub best_bid: Option<Price>,
    pub best_ask: Option<Price>,

    pub timestamp_counter: Timestamp,
    pub sequence_number: Sequence,

    pub wal_tx: W,
}

impl<W: WalSink> Orderbook<W> {
    pub fn new(wal_tx: W) -> Self {
        Self {
            orders: SlotMap::with_key(),
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            best_bid: None,
            best_ask: None,
            timestamp_counter: 0,
            sequence_number: 0,
            wal_tx,
        }
    }

    fn next_timestamp(&mut self) -> Timestamp {
        self.timestamp_counter += 1;
        self.timestamp_counter
    }

    fn next_sequence(&mut self) -> Sequence {
        self.sequence_number += 1;
        self.sequence_number
    }

    fn best_ask_price(&self) -> Option<Price> {
        self.asks.keys().next().cloned()
    }

    fn best_bid_price(&self) -> Option<Price> {
        self.bids.keys().next_back().cloned()
    }

    /// Check if an order quantity can be completely filled at better-or-equal prices
    fn is_fillable(&self, side: Side, mut qty: Qty, price_limit: Price) -> bool {
        if qty == 0 {
            return true;
        }

        match side {
            Side::Buy => {
                // Buyer consumes asks from lowest price up to their limit
                for (&price, pl) in self.asks.iter() {
                    if price > price_limit {
                        break; // Stop if price is worse than limit
                    }
                    if pl.total_qty >= qty {
                        return true; // Can fill remaining qty at this price
                    }
                    qty = qty.saturating_sub(pl.total_qty);
                }
            }
            Side::Sell => {
                // Seller consumes bids from highest price down to their limit
                for (&price, pl) in self.bids.iter().rev() {
                    if price < price_limit {
                        break; // Stop if price is worse than limit
                    }
                    if pl.total_qty >= qty {
                        return true; // Can fill remaining qty at this price
                    }
                    qty = qty.saturating_sub(pl.total_qty);
                }
            }
        }

        qty == 0 // Return true only if all qty was matched
    }

    /// Insert an order based on its type
    pub fn get_snapshot(&self) -> (Vec<(Price, Qty)>, Vec<(Price, Qty)>) {
        let bids: Vec<(Price, Qty)> = self.bids.iter()
            .rev() // bids are sorted ascending, but we want best (highest) first
            .map(|(&price, level)| (price, level.total_qty))
            .collect();

        let asks: Vec<(Price, Qty)> = self.asks.iter()
            .map(|(&price, level)| (price, level.total_qty))
            .collect();

        (bids, asks)
    }

    /// Cancel an existing order by key
    pub fn cancel_order(&mut self, key: OrderKey) -> Option<OrderEntry> {
        if let Some(entry) = self.orders.remove(key) {
            // Remove from price level
            if let Some(price_level) = match entry.side {
                Side::Buy => self.bids.get_mut(&entry.price),
                Side::Sell => self.asks.get_mut(&entry.price),
            } {
                price_level.remove_order(key);
                price_level.total_qty = price_level.total_qty.saturating_sub(entry.order.qty);

                // Remove empty price levels
                if price_level.is_empty() {
                    match entry.side {
                        Side::Buy => { self.bids.remove(&entry.price); }
                        Side::Sell => { self.asks.remove(&entry.price); }
                    }
                    // Update best prices if we removed the best level
                    if self.best_bid == Some(entry.price) {
                        self.best_bid = self.best_bid_price();
                    }
                    if self.best_ask == Some(entry.price) {
                        self.best_ask = self.best_ask_price();
                    }
                }
            }

            // Emit cancel event
            let seq = self.next_sequence();
            self.wal_tx.push(WalEvent::CancelOrder {
                seq,
                key,
                side: entry.side,
                price: entry.price,
                remaining_qty: entry.order.qty, // Full remaining since it's a cancel
            });

            Some(entry)
        } else {
            None
        }
    }

    pub fn insert_order(&mut self, mut order: Order) {
        order.timestamp = self.next_timestamp();
        let seq = self.next_sequence();

        match order.order_type {
            OrderType::Market => {
                // Market orders: consume opposite side until filled or book exhausted
                let mut remaining = order.qty;
                self.match_into(order.side, &mut remaining, None, None);

                // emit NewOrder WAL for ephemeral market order
                self.wal_tx.push(WalEvent::NewOrder {
                    seq,
                    key: None,
                    order,
                });
                // any remaining is dropped
            }

            OrderType::GoodTillCancel => {
                self.insert_limit_order(order, seq, true); // can rest remainder
            }

            OrderType::FillOrKill => {
                // Must fill completely or reject entirely
                // Check if the entire order can be filled at better-or-equal prices
                let fillable = self.is_fillable(order.side, order.qty, order.price);

                // Always emit the NewOrder event (even for rejected orders)
                self.wal_tx.push(WalEvent::NewOrder {
                    seq,
                    key: None,
                    order: order.clone(),
                });

                if fillable {
                    // Can fill completely - execute the match
                    let mut remaining = order.qty;
                    self.match_into(order.side, &mut remaining, Some(order.price), None);
                    // remaining should be 0 here if is_fillable was correct
                }
                // If not fillable, no trades are executed (rejected)
            }

            OrderType::FillAndKill => {
                // Fill as much as possible immediately, cancel remainder (don't rest)
                let mut remaining = order.qty;
                self.match_into(order.side, &mut remaining, Some(order.price), None);

                // Emit NewOrder WAL for the ephemeral FAK order
                self.wal_tx.push(WalEvent::NewOrder {
                    seq,
                    key: None,
                    order,
                });
                // any remaining is cancelled (not rested)
            }
        }
    }

    /// Helper: Insert a limit-style order that may rest
    fn insert_limit_order(&mut self, mut order: Order, seq: Sequence, can_rest: bool) {
        // is marketable now?
        let marketable = match order.side {
            Side::Buy => self.best_ask_price().map_or(false, |ask| order.price >= ask),
            Side::Sell => self.best_bid_price().map_or(false, |bid| order.price <= bid),
        };

        let mut remaining = order.qty;
        if marketable {
            // try to match immediately
            self.match_into(order.side, &mut remaining, Some(order.price), None);
        }

        if remaining == 0 {
            // fully filled
            self.wal_tx.push(WalEvent::NewOrder {
                seq,
                key: None,
                order,
            });
            return;
        }

        // If we can't rest (e.g., for FAK), we're done
        if !can_rest {
            self.wal_tx.push(WalEvent::NewOrder {
                seq,
                key: None,
                order,
            });
            return;
        }

        // Rest the remainder
        order.qty = remaining;

        let entry = OrderEntry {
            order: order.clone(),
            price: order.price,
            side: order.side,
        };
        let key = self.orders.insert(entry);

        // get or create the corresponding price level
        let pl = match order.side {
            Side::Buy => self.bids.entry(order.price).or_insert_with(PriceLevel::new),
            Side::Sell => self.asks.entry(order.price).or_insert_with(PriceLevel::new),
        };

        // push into price level
        pl.push_order(key);

        // update aggregates
        pl.total_qty = pl.total_qty.saturating_add(order.qty);
        pl.order_count = pl.order_count.saturating_add(1);

        // update best pointers
        match order.side {
            Side::Buy => {
                if self.best_bid.map_or(true, |b| order.price > b) {
                    self.best_bid = Some(order.price);
                }
            }
            Side::Sell => {
                if self.best_ask.map_or(true, |a| order.price < a) {
                    self.best_ask = Some(order.price);
                }
            }
        }

        // emit NewOrder WAL for resting order
        if let Some(entry) = self.orders.get(key) {
            self.wal_tx.push(WalEvent::NewOrder {
                seq,
                key: Some(key),
                order: entry.order.clone(),
            });
        }
    }

    /// Core matching loop: taker of `side` will consume liquidity on opposite book.
    /// price_limit: Some(price) for limit taker, None for market taker
    /// taker_key: Some(key) if taker is a resting order (so trades reference it), None if ephemeral
    fn match_into(
        &mut self,
        side: Side,
        remaining: &mut Qty,
        price_limit: Option<Price>,
        taker_key: Option<OrderKey>,
    ) {
        loop {
            if *remaining == 0 {
                break;
            }

            // Pick best opposite price
            let opt_price = match side {
                Side::Buy => self.best_ask_price(),
                Side::Sell => self.best_bid_price(),
            };
            let price = match opt_price {
                None => break, // no liquidity
                Some(p) => p,
            };

            // Respect taker's price limit (if any)
            if let Some(limit) = price_limit {
                match side {
                    Side::Buy => {
                        if price > limit {
                            break;
                        }
                    }
                    Side::Sell => {
                        if price < limit {
                            break;
                        }
                    }
                }
            }

            // Get the price level map reference first (to avoid borrowing conflicts)
            let price_level_map = match side {
                Side::Buy => &mut self.asks,
                Side::Sell => &mut self.bids,
            };

            let _pl_exists = match price_level_map.get_mut(&price) {
                Some(_pl) => true,
                None => {
                    // level not present (concurrent removal), refresh pointers and continue
                    self.best_ask = self.best_ask_price();
                    self.best_bid = self.best_bid_price();
                    continue;
                }
            };

            // Process makers from front of queue (FIFO)
            loop {
                if *remaining == 0 {
                    break;
                }

                // Peek at the front maker without holding borrow
                let maker_key = {
                    let temp_pl = match side {
                        Side::Buy => self.asks.get(&price),
                        Side::Sell => self.bids.get(&price),
                    };
                    match temp_pl.and_then(|pl| pl.peek_front()) {
                        Some(key) => key,
                        None => break, // no more makers at this price
                    }
                };

                // Check if maker exists
                if !self.orders.contains_key(maker_key) {
                    // Maker not found - remove from queue
                    if let Some(pl) = match side {
                        Side::Buy => self.asks.get_mut(&price),
                        Side::Sell => self.bids.get_mut(&price),
                    } {
                        pl.pop_front();
                    }
                    continue;
                }

                // Process the maker - first check if we can fill
                let maker_info = self.orders.get(maker_key).map(|entry| entry.order.qty);
                let fill = match maker_info {
                    Some(maker_qty) => std::cmp::min(*remaining, maker_qty),
                    None => continue, // should not happen
                };

                // Apply fill to remaining
                *remaining = remaining.saturating_sub(fill);

                // Update price level total
                if let Some(pl) = match side {
                    Side::Buy => self.asks.get_mut(&price),
                    Side::Sell => self.bids.get_mut(&price),
                } 

                {
                    pl.total_qty = pl.total_qty.saturating_sub(fill);
                }

                // Mutate the maker entry
                let was_fully_filled = if let Some(maker_entry) = self.orders.get_mut(maker_key) {
                    maker_entry.order.qty = maker_entry.order.qty.saturating_sub(fill);
                    maker_entry.order.qty == 0
                } else {
                    false // should not happen
                };

                // Generate sequence and emit trade
                let seq = self.next_sequence();
                self.wal_tx.push(WalEvent::Trade {
                    seq,
                    maker: maker_key,
                    taker: taker_key,
                    price,
                    qty: fill,
                });

                // if maker fully filled → remove from queue and global orders
                if was_fully_filled {
                    // Get maker order info before removing it
                    let maker_order = self.orders.get(maker_key).unwrap().order.clone();

                    // Remove from price level queue
                    if let Some(pl) = match side {
                        Side::Buy => self.asks.get_mut(&price),
                        Side::Sell => self.bids.get_mut(&price),
                    } {
                        pl.pop_front();
                    }

                    // remove the entry from global orders
                    self.orders.remove(maker_key);

                    // emit cancel event for bookkeeping
                    let seq_cancel = self.next_sequence();
                    self.wal_tx.push(WalEvent::CancelOrder {
                        seq: seq_cancel,
                        key: maker_key,
                        side: maker_order.side,
                        price: maker_order.price,
                        remaining_qty: 0, // Fully filled
                    });
                } else {
                    // maker partially filled — stays at front of queue
                    break; // don't process more makers until this one is done
                }
            } // end inner while through queue

            // If level empty, remove it and refresh best pointers
            let level_empty = match side {
                Side::Buy => self.asks.get(&price).map_or(true, |pl| pl.is_empty()),
                Side::Sell => self.bids.get(&price).map_or(true, |pl| pl.is_empty()),
            };

            if level_empty {
                match side {
                    Side::Buy => {
                        self.asks.remove(&price);
                        self.best_ask = self.best_ask_price();
                    }
                    Side::Sell => {
                        self.bids.remove(&price);
                        self.best_bid = self.best_bid_price();
                    }
                }
            }

            // Outer loop repeats if remaining > 0 and next price level is matchable
        } // end outer loop
    }
}
