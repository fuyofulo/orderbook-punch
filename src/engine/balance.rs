use std::collections::HashMap;

pub type AccountId = u64;
pub type Amount = u128; // high-precision integer arithmetic
pub type Price = i64;   // matches orderbook Price
pub type Qty = u64;     // matches orderbook Qty

/// Asset type for deposits and withdrawals
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Asset {
    Base,   // Base currency (e.g., BTC in BTC/USDC)
    Quote,  // Quote currency (e.g., USDC in BTC/USDC)
}

/// One asset balance: available + locked.
/// Locked = reserved for resting orders.
#[derive(Debug, Clone, Default)]
pub struct AssetBalance {
    pub available: Amount,
    pub locked: Amount,
}

impl AssetBalance {
    #[inline]
    pub fn deposit(&mut self, amt: Amount) {
        self.available = self.available.saturating_add(amt);
    }

    #[inline]
    pub fn withdraw(&mut self, amt: Amount) -> bool {
        if self.available < amt {
            return false;
        }
        self.available -= amt;
        true
    }

    #[inline]
    pub fn lock(&mut self, amt: Amount) -> bool {
        if self.available < amt {
            return false;
        }
        self.available -= amt;
        self.locked += amt;
        true
    }

    #[inline]
    pub fn unlock(&mut self, amt: Amount) {
        // unlocking never fails, but saturating safety never hurts
        self.locked = self.locked.saturating_sub(amt);
        self.available = self.available.saturating_add(amt);
    }

    #[inline]
    pub fn deduct_locked(&mut self, amt: Amount) -> bool {
        if self.locked < amt {
            return false;
        }
        self.locked -= amt;
        true
    }
}

/// Balances for an account in a **single market**.
/// base = e.g. BTC, quote = e.g. USDC.
/// Engine will never care about decimals, only about integers.
///
/// Example:
/// - Buy order locks QUOTE.
/// - Sell order locks BASE.
/// - Trades move BASE ↔ QUOTE accordingly.
#[derive(Debug, Clone, Default)]
pub struct UserBalances {
    pub base: AssetBalance,
    pub quote: AssetBalance,
}

/// The global balance store inside the engine.
/// Only accessed from the engine actor thread, so no locks needed.
#[derive(Debug, Default)]
pub struct BalanceManager {
    pub accounts: HashMap<AccountId, UserBalances>,
}

impl BalanceManager {
    pub fn new() -> Self {
        Self {
            accounts: HashMap::new(),
        }
    }

    /// Create an account if missing.
    #[inline]
    pub fn ensure_account(&mut self, id: AccountId) {
        self.accounts.entry(id).or_default();
    }

    /// Deposit into an account's asset.
    pub fn deposit(&mut self, id: AccountId, asset: Asset, amt: Amount) -> Result<(), &'static str> {
        if amt == 0 {
            return Err("Cannot deposit zero amount");
        }
        self.ensure_account(id);
        let account = self.accounts.get_mut(&id).unwrap();
        match asset {
            Asset::Base => account.base.deposit(amt),
            Asset::Quote => account.quote.deposit(amt),
        }
        Ok(())
    }

    /// Withdraw if enough available (used for off-ramp).
    pub fn withdraw(&mut self, id: AccountId, asset: Asset, amt: Amount) -> Result<(), &'static str> {
        if amt == 0 {
            return Err("Cannot withdraw zero amount");
        }
        self.ensure_account(id);
        let account = self.accounts.get_mut(&id).unwrap();
        let success = match asset {
            Asset::Base => account.base.withdraw(amt),
            Asset::Quote => account.quote.withdraw(amt),
        };
        if !success {
            return Err("Insufficient available balance");
        }
        Ok(())
    }

    /// When creating a BUY order:
    /// - Lock (price * qty) quote units.
    pub fn lock_quote(&mut self, id: AccountId, amt: Amount) -> Result<(), &'static str> {
        if amt == 0 {
            return Err("Cannot lock zero amount");
        }
        self.ensure_account(id);
        if !self.accounts.get_mut(&id).unwrap().quote.lock(amt) {
            return Err("Insufficient available quote balance for lock");
        }
        Ok(())
    }

    /// When creating a SELL order:
    /// - Lock qty base units.
    pub fn lock_base(&mut self, id: AccountId, amt: Amount) -> Result<(), &'static str> {
        if amt == 0 {
            return Err("Cannot lock zero amount");
        }
        self.ensure_account(id);
        if !self.accounts.get_mut(&id).unwrap().base.lock(amt) {
            return Err("Insufficient available base balance for lock");
        }
        Ok(())
    }

    /// Unlock unused (qty that didn't rest or didn't get filled).
    pub fn unlock_base(&mut self, id: AccountId, amt: Amount) -> Result<(), &'static str> {
        if amt == 0 {
            return Ok(()); // Unlocking zero is a no-op
        }
        if let Some(acc) = self.accounts.get_mut(&id) {
            acc.base.unlock(amt);
            Ok(())
        } else {
            Err("Account not found")
        }
    }

    pub fn unlock_quote(&mut self, id: AccountId, amt: Amount) -> Result<(), &'static str> {
        if amt == 0 {
            return Ok(()); // Unlocking zero is a no-op
        }
        if let Some(acc) = self.accounts.get_mut(&id) {
            acc.quote.unlock(amt);
            Ok(())
        } else {
            Err("Account not found")
        }
    }

    /// Deduct locked amount (final settlement of a trade).
    pub fn deduct_locked_base(&mut self, id: AccountId, amt: Amount) -> Result<(), &'static str> {
        if amt == 0 {
            return Err("Cannot deduct zero amount");
        }
        self.ensure_account(id);
        if !self.accounts.get_mut(&id).unwrap().base.deduct_locked(amt) {
            return Err("Insufficient locked base balance");
        }
        Ok(())
    }

    pub fn deduct_locked_quote(&mut self, id: AccountId, amt: Amount) -> Result<(), &'static str> {
        if amt == 0 {
            return Err("Cannot deduct zero amount");
        }
        self.ensure_account(id);
        if !self.accounts.get_mut(&id).unwrap().quote.deduct_locked(amt) {
            return Err("Insufficient locked quote balance");
        }
        Ok(())
    }

    /// Get account balances (for inspection/debugging).
    pub fn get_balances(&self, id: AccountId) -> Option<&UserBalances> {
        self.accounts.get(&id)
    }


    /// Move assets after Trade.
    ///
    /// For a BUY trade (buyer buys base with quote):
    ///   buyer: pays (price * qty) quote (from locked), receives qty base
    ///   seller: pays qty base (from locked), receives (price * qty) quote
    ///
    /// For a SELL trade (seller sells base for quote):
    ///   seller: pays qty base (from locked), receives (price * qty) quote
    ///   buyer: pays (price * qty) quote (from locked), receives qty base
    ///
    /// Handles self-trades (buyer == seller) correctly.
    pub fn settle_trade(
        &mut self,
        buyer: AccountId,
        seller: AccountId,
        qty: Qty,
        price: Price,
    ) -> Result<(), &'static str> {
        // Ensure accounts exist
        self.ensure_account(buyer);
        self.ensure_account(seller);

        // Calculate cost (price * qty), handling negative prices (though they shouldn't occur)
        let cost = if price >= 0 {
            (price as u128).saturating_mul(qty as u128)
        } else {
            return Err("Negative price not allowed");
        };

        if buyer == seller {
            // Self-trade: no net asset movement, just unlock the appropriate amounts
            // This is a rare case but should be handled correctly
            let account = self.accounts.get_mut(&buyer).unwrap();

            // For self-trade, we just unlock the amounts that were locked
            // The trade effectively cancels itself out
            account.quote.unlock(cost);
            account.base.unlock(qty as u128);
            return Ok(());
        }

        // Regular trade between different accounts
        {
            let buyer_acc = self.accounts.get_mut(&buyer).unwrap();
            // Buyer: deduct locked quote (payment), add base (received)
            if !buyer_acc.quote.deduct_locked(cost) {
                return Err("Buyer insufficient locked quote");
            }
            buyer_acc.base.available = buyer_acc.base.available.saturating_add(qty as u128);
        }

        {
            let seller_acc = self.accounts.get_mut(&seller).unwrap();
            // Seller: deduct locked base (delivered), add quote (received)
            if !seller_acc.base.deduct_locked(qty as u128) {
                return Err("Seller insufficient locked base");
            }
            seller_acc.quote.available = seller_acc.quote.available.saturating_add(cost);
        }

        Ok(())
    }
}
