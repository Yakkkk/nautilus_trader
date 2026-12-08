// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! In-process split submission tracking and cache-reconciliation handoff.

use std::{
    sync::{Arc, LazyLock, Weak},
    time::Duration,
};

use ahash::{AHashMap, AHashSet};
use alloy_primitives::Address;
use futures_util::stream::{FuturesUnordered, StreamExt};
use indexmap::IndexMap;
use nautilus_common::signal::Signal;
use nautilus_core::{
    UUID4, UnixNanos, string::conversions::title_case, time::get_atomic_clock_realtime,
};
use nautilus_live::ExecutionEventEmitter;
use nautilus_model::{
    data::{CustomData, DataType},
    enums::PositionSide,
    identifiers::{AccountId, InstrumentId},
    reports::PositionStatusReport,
    types::{AccountBalance, Money, Quantity},
};
use parking_lot::Mutex;
use rust_decimal::Decimal;
use ustr::Ustr;

use super::{
    collateral::{CollateralLocks, RefreshTicket},
    reports::{apply_collateral_refresh, get_pusd_currency},
    settlement::SettlementRegistry,
};
use crate::{
    common::{consts::USDC_DECIMALS, enums::PolymarketSignatureType},
    http::{
        clob::PolymarketClobHttpClient,
        query::{AssetType, GetBalanceAllowanceParams},
        relayer::{PolymarketRelayerHttpClient, RelayerTransactionState},
    },
};

const SIGNAL_NAME: &str = "polymarket_split_complete";
const CONDITIONAL_SCALE: Decimal = Decimal::from_parts(1_000_000, 0, 0, false, 0);

const FAST_PATH_MAX_ATTEMPTS: usize = 20;
const FAST_PATH_POLL_INTERVAL: Duration = Duration::from_secs(1);
const STATUS_QUERY_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_RECORDED_COMMANDS: usize = 64;

type SplitRegistry = AHashMap<(Address, AccountId), Weak<SplitReconciliation>>;

static SPLIT_RECONCILIATIONS: LazyLock<Mutex<SplitRegistry>> =
    LazyLock::new(|| Mutex::new(AHashMap::new()));

/// Coordinates split submissions with the execution client's periodic reconciliation.
#[derive(Debug)]
pub(crate) struct SplitReconciliation {
    account_id: AccountId,
    deposit_wallet: Address,
    inner: Mutex<SplitInner>,
    relayer: Mutex<Option<PolymarketRelayerHttpClient>>,
    collateral_locks: Arc<Mutex<CollateralLocks>>,
    settlement: Arc<SettlementRegistry>,
    emitter: ExecutionEventEmitter,
}

#[derive(Debug, Default)]
struct SplitInner {
    next_id: u64,
    revision: u64,
    generation: u64,
    active: bool,
    operations: AHashMap<u64, SplitOperation>,
    leg_revisions: AHashMap<InstrumentId, u64>,
    completed_transactions: AHashSet<String>,
    commands: IndexMap<UUID4, CommandState>,
}

#[derive(Clone, Debug)]
struct SplitOperation {
    condition_id: String,
    legs: Vec<SplitLeg>,
    amount: Decimal,
    transaction_id: Option<String>,
    phase: SplitPhase,
    last_polled_command: Option<UUID4>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SplitPhase {
    FastPath,
    Periodic,
    Confirmed,
    Applying,
    Completed,
}

#[derive(Clone, Debug)]
pub(crate) struct SplitLeg {
    pub(crate) instrument_id: InstrumentId,
    pub(crate) token_id: String,
    pub(crate) asset_type: AssetType,
}

#[derive(Debug)]
pub(crate) struct SplitRequest {
    pub(crate) condition_id: String,
    pub(crate) legs: Vec<SplitLeg>,
    pub(crate) amount: Decimal,
}

/// Snapshot of the split state when a position report collection starts.
#[derive(Clone, Debug)]
pub(super) struct SplitReportGate {
    pub(super) command_id: UUID4,
    pub(super) revision: u64,
    pub(super) legs: Vec<SplitLeg>,
}

/// Per-command reconciliation provenance used for fallback and completion validation.
#[derive(Debug)]
struct CommandState {
    revision: u64,
    synthetic_blocked: AHashSet<InstrumentId>,
}

/// Registers a split-enabled execution client's wallet reconciliation context.
pub(super) fn register(
    account_id: AccountId,
    deposit_wallet: Address,
    collateral_locks: Arc<Mutex<CollateralLocks>>,
    settlement: Arc<SettlementRegistry>,
    emitter: ExecutionEventEmitter,
) -> anyhow::Result<Arc<SplitReconciliation>> {
    let key = (deposit_wallet, account_id);
    let mut registry = SPLIT_RECONCILIATIONS.lock();
    ensure_registry_slot(&mut registry, account_id, deposit_wallet)?;

    let state = Arc::new(SplitReconciliation {
        account_id,
        deposit_wallet,
        inner: Mutex::new(SplitInner {
            active: true,
            ..SplitInner::default()
        }),
        relayer: Mutex::new(None),
        collateral_locks,
        settlement,
        emitter,
    });
    registry.insert(key, Arc::downgrade(&state));
    Ok(state)
}

fn ensure_registry_slot(
    registry: &mut SplitRegistry,
    account_id: AccountId,
    deposit_wallet: Address,
) -> anyhow::Result<()> {
    registry.retain(|_, weak| weak.strong_count() > 0);
    if registry
        .get(&(deposit_wallet, account_id))
        .is_some_and(|weak| weak.strong_count() > 0)
    {
        anyhow::bail!(
            "split reconciliation is already active for account {account_id} and Deposit Wallet {deposit_wallet:#x}"
        );
    }
    Ok(())
}

/// Binds a position client to the configured execution account and wallet.
pub(crate) fn bind(
    deposit_wallet: Address,
    account_id: AccountId,
) -> anyhow::Result<Arc<SplitReconciliation>> {
    let state = SPLIT_RECONCILIATIONS
        .lock()
        .get(&(deposit_wallet, account_id))
        .and_then(Weak::upgrade)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "split reconciliation is not active for account {account_id} and Deposit Wallet {deposit_wallet:#x}"
            )
        })?;
    anyhow::ensure!(
        state.inner.lock().active,
        "split reconciliation for account {account_id} and Deposit Wallet {deposit_wallet:#x} is stopped"
    );
    Ok(state)
}

impl SplitReconciliation {
    pub(crate) fn set_relayer(&self, relayer: PolymarketRelayerHttpClient) {
        *self.relayer.lock() = Some(relayer);
    }

    pub(super) fn clear(&self) {
        let mut inner = self.inner.lock();
        clear_inner(&mut inner);
    }

    /// Revokes the registry entry so a replacement client can register during shutdown.
    ///
    /// Background tasks may still hold a strong reference while a venue request is in flight, so
    /// registration must not depend on their termination.
    pub(super) fn shutdown(&self) {
        {
            let mut inner = self.inner.lock();
            inner.active = false;
            clear_inner(&mut inner);
        }

        let key = (self.deposit_wallet, self.account_id);
        let mut registry = SPLIT_RECONCILIATIONS.lock();
        if registry
            .get(&key)
            .is_some_and(|weak| std::ptr::eq(weak.as_ptr(), self))
        {
            registry.remove(&key);
        }
    }

    pub(super) fn activate(self: &Arc<Self>) -> anyhow::Result<()> {
        let mut inner = self.inner.lock();
        if inner.active {
            return Ok(());
        }

        let key = (self.deposit_wallet, self.account_id);
        let mut registry = SPLIT_RECONCILIATIONS.lock();
        ensure_registry_slot(&mut registry, self.account_id, self.deposit_wallet)?;
        inner.active = true;
        registry.insert(key, Arc::downgrade(self));
        Ok(())
    }

    pub(super) fn begin_collateral_refresh(&self) -> (RefreshTicket, bool) {
        let mut locks = self.collateral_locks.lock();
        let ticket = locks.begin_refresh(&self.settlement);
        let forced = locks.needs_forced_refresh(!ticket.confirmed.is_empty());
        (ticket, forced)
    }

    pub(super) fn apply_collateral_refresh(
        &self,
        ticket: RefreshTicket,
        total: Money,
        now: UnixNanos,
    ) -> anyhow::Result<Option<AccountBalance>> {
        apply_collateral_refresh(
            &self.collateral_locks,
            &self.settlement,
            &self.emitter,
            ticket,
            total,
            now,
        )
    }

    pub(crate) fn begin_operation(
        self: &Arc<Self>,
        request: SplitRequest,
    ) -> anyhow::Result<SplitOperationGuard> {
        let SplitRequest {
            condition_id,
            legs,
            amount,
        } = request;
        let mut inner = self.inner.lock();
        anyhow::ensure!(
            inner.active,
            "split reconciliation is stopped for account {}",
            self.account_id
        );
        inner.next_id = inner.next_id.saturating_add(1);
        let operation_id = inner.next_id;
        bump_leg_revisions(&mut inner, legs.iter().map(|leg| leg.instrument_id));
        inner.operations.insert(
            operation_id,
            SplitOperation {
                condition_id,
                legs,
                amount,
                transaction_id: None,
                phase: SplitPhase::FastPath,
                last_polled_command: None,
            },
        );

        Ok(SplitOperationGuard {
            state: Arc::clone(self),
            operation_id,
            armed: true,
        })
    }

    /// Polls handed-off pending transactions.
    ///
    /// Every transaction ID and command ID pair is queried at most once. Confirmed operations are
    /// never queried again; a local application that could not be completed is retried here.
    pub(super) async fn begin_report(&self, command_id: UUID4) -> SplitReportGate {
        self.retry_confirmed_operations();

        let targets = {
            let mut inner = self.inner.lock();
            let mut targets = Vec::new();
            let mut seen = AHashSet::new();

            for operation in inner.operations.values_mut() {
                let Some(transaction_id) = operation.transaction_id.clone() else {
                    continue;
                };

                match operation.phase {
                    SplitPhase::Periodic => {}
                    _ => continue,
                }

                if operation.last_polled_command == Some(command_id) {
                    continue;
                }
                operation.last_polled_command = Some(command_id);

                if seen.insert(transaction_id.clone()) {
                    targets.push(transaction_id);
                }
            }
            targets
        };

        let relayer = if targets.is_empty() {
            None
        } else {
            self.relayer.lock().clone()
        };

        if let Some(relayer) = relayer {
            let mut queries = FuturesUnordered::new();

            for transaction_id in targets {
                let relayer = relayer.clone();
                queries.push(async move {
                    let result = tokio::time::timeout(
                        STATUS_QUERY_TIMEOUT,
                        relayer.get_transaction(&transaction_id),
                    )
                    .await;
                    (transaction_id, result)
                });
            }

            while let Some((transaction_id, result)) = queries.next().await {
                match result {
                    Ok(Ok(transaction)) => match transaction.state {
                        RelayerTransactionState::Confirmed => {
                            self.confirm_transaction(&transaction_id);
                        }
                        RelayerTransactionState::Failed | RelayerTransactionState::Invalid => {
                            self.fail_transaction(&transaction_id);
                        }
                        _ => {}
                    },
                    Ok(Err(e)) if !e.is_retryable() => {
                        log::warn!(
                            "Split transaction {transaction_id} status query failed with non-retryable error: {e}"
                        );
                        self.fail_transaction(&transaction_id);
                    }
                    Ok(Err(e)) => {
                        log::debug!(
                            "Split transaction {transaction_id} status query failed: {e}; deferring"
                        );
                    }
                    Err(_) => {
                        log::debug!(
                            "Split transaction {transaction_id} status query timed out; deferring"
                        );
                    }
                }
            }
        }

        let inner = self.inner.lock();
        let legs = inner
            .operations
            .values()
            .flat_map(|operation| operation.legs.iter())
            .fold(IndexMap::new(), |mut legs, leg| {
                legs.entry(leg.instrument_id).or_insert_with(|| leg.clone());
                legs
            })
            .into_values()
            .collect();
        SplitReportGate {
            command_id,
            revision: inner.revision,
            legs,
        }
    }

    pub(super) fn record_report(
        &self,
        command_id: UUID4,
        revision: u64,
        covered_legs: &AHashSet<InstrumentId>,
        synthetic_blocked: AHashSet<InstrumentId>,
    ) {
        let mut inner = self.inner.lock();
        for operation in inner.operations.values_mut() {
            if operation.phase == SplitPhase::Completed {
                operation
                    .legs
                    .retain(|leg| !covered_legs.contains(&leg.instrument_id));
            }
        }
        inner.operations.retain(|_, operation| {
            operation.phase != SplitPhase::Completed || !operation.legs.is_empty()
        });

        if inner.commands.len() >= MAX_RECORDED_COMMANDS {
            inner.commands.shift_remove_index(0);
        }
        inner.commands.insert(
            command_id,
            CommandState {
                revision,
                synthetic_blocked,
            },
        );
    }

    /// Returns whether a report command remains valid for the requested account and legs.
    pub(super) fn position_reconciliation_is_current(
        &self,
        command_id: UUID4,
        key: (InstrumentId, AccountId),
    ) -> bool {
        let (instrument_id, account_id) = key;
        if account_id != self.account_id {
            return true;
        }

        let inner = self.inner.lock();
        let Some(command) = inner.commands.get(&command_id) else {
            return false;
        };

        !command.synthetic_blocked.contains(&instrument_id)
            && inner
                .leg_revisions
                .get(&instrument_id)
                .is_none_or(|revision| *revision <= command.revision)
    }

    fn confirm_operation(&self, operation_id: u64, transaction_id: &str) {
        let target_id = {
            let mut inner = self.inner.lock();

            // A completed transaction already produced its one completion signal. A repeated
            // confirmation can only be a duplicate operation: end it without another local
            // application.
            if inner.completed_transactions.contains(transaction_id) {
                discard_operation(&mut inner, operation_id);
                return;
            }

            if !inner.operations.contains_key(&operation_id) {
                return;
            }

            // A duplicate submission may return the transaction ID already tracked by another
            // operation. Merge the confirmation into that operation so one local application and
            // one completion signal cover the transaction.
            let target_id = inner
                .operations
                .iter()
                .find(|(id, candidate)| {
                    **id != operation_id
                        && candidate.transaction_id.as_deref() == Some(transaction_id)
                })
                .map_or(operation_id, |(id, _)| *id);

            let target_handled = inner.operations.get(&target_id).is_some_and(|operation| {
                matches!(
                    operation.phase,
                    SplitPhase::Confirmed | SplitPhase::Applying | SplitPhase::Completed
                )
            });

            if target_handled {
                if target_id != operation_id {
                    discard_operation(&mut inner, operation_id);
                }
                return;
            }

            let leg_ids = {
                let Some(target) = inner.operations.get_mut(&target_id) else {
                    return;
                };
                target.phase = SplitPhase::Confirmed;
                target.transaction_id = Some(transaction_id.to_string());
                target
                    .legs
                    .iter()
                    .map(|leg| leg.instrument_id)
                    .collect::<Vec<_>>()
            };
            bump_leg_revisions(&mut inner, leg_ids);

            if target_id != operation_id {
                discard_operation(&mut inner, operation_id);
            }

            target_id
        };

        self.apply_confirmed_operation(target_id);
    }

    fn retry_confirmed_operations(&self) {
        let pending = {
            let inner = self.inner.lock();
            inner
                .operations
                .iter()
                .filter_map(|(operation_id, operation)| {
                    (operation.phase == SplitPhase::Confirmed).then_some(*operation_id)
                })
                .collect::<Vec<_>>()
        };

        for operation_id in pending {
            self.apply_confirmed_operation(operation_id);
        }
    }

    fn apply_confirmed_operation(&self, operation_id: u64) {
        let (transaction_id, condition_id, legs, amount) = {
            let mut inner = self.inner.lock();
            let Some(operation) = inner.operations.get_mut(&operation_id) else {
                return;
            };

            if operation.phase != SplitPhase::Confirmed {
                return;
            }
            let Some(transaction_id) = operation.transaction_id.clone() else {
                return;
            };
            operation.phase = SplitPhase::Applying;
            (
                transaction_id,
                operation.condition_id.clone(),
                operation.legs.clone(),
                operation.amount,
            )
        };

        if let Err(e) = self.apply_confirmed_split(&transaction_id, &condition_id, &legs, amount) {
            log::error!(
                "Split transaction {transaction_id} confirmed but its local collateral projection could not be applied: {e}; retrying on the next position report"
            );
            let mut inner = self.inner.lock();
            if let Some(operation) = inner.operations.get_mut(&operation_id)
                && operation.phase == SplitPhase::Applying
            {
                operation.phase = SplitPhase::Confirmed;
            }
            return;
        }

        let mut inner = self.inner.lock();
        if let Some(operation) = inner.operations.get_mut(&operation_id) {
            operation.phase = SplitPhase::Completed;
        }
        inner.completed_transactions.insert(transaction_id);
    }

    fn apply_confirmed_split(
        &self,
        transaction_id: &str,
        condition_id: &str,
        legs: &[SplitLeg],
        amount: Decimal,
    ) -> anyhow::Result<()> {
        let currency = get_pusd_currency();
        let amount_money = Money::from_decimal(amount, currency)?;
        let now = get_atomic_clock_realtime().get_time_ns();
        let value =
            split_complete_payload(self.account_id, condition_id, transaction_id, legs, amount);

        let mut locks = self.collateral_locks.lock();
        locks
            .apply_split_debit(amount_money, |balance| {
                self.emitter
                    .try_emit_account_state(vec![*balance], vec![], true, now, None)?;
                let signal = Signal::new(Ustr::from(SIGNAL_NAME), value, now, now);
                let data_type =
                    DataType::new(&format!("Signal{}", title_case(SIGNAL_NAME)), None, None);
                self.emitter
                    .try_send_custom_data(CustomData::new(Arc::new(signal), data_type))
            })?
            .ok_or_else(|| {
                anyhow::anyhow!("remote collateral total is not available for the split projection")
            })?;
        Ok(())
    }

    fn confirm_transaction(&self, transaction_id: &str) {
        let operation_ids = {
            let inner = self.inner.lock();
            inner
                .operations
                .iter()
                .filter(|(_, operation)| {
                    operation.transaction_id.as_deref() == Some(transaction_id)
                })
                .map(|(operation_id, _)| *operation_id)
                .collect::<Vec<_>>()
        };

        for operation_id in operation_ids {
            self.confirm_operation(operation_id, transaction_id);
        }
    }

    fn fail_transaction(&self, transaction_id: &str) {
        let mut inner = self.inner.lock();
        let operation_ids = inner
            .operations
            .iter()
            .filter(|(_, operation)| {
                operation.transaction_id.as_deref() == Some(transaction_id)
                    && matches!(operation.phase, SplitPhase::FastPath | SplitPhase::Periodic)
            })
            .map(|(operation_id, _)| *operation_id)
            .collect::<Vec<_>>();

        for operation_id in operation_ids {
            discard_operation(&mut inner, operation_id);
        }
    }

    fn abandon_operation(&self, operation_id: u64) {
        let mut inner = self.inner.lock();
        let removable = inner
            .operations
            .get(&operation_id)
            .is_some_and(|operation| {
                matches!(operation.phase, SplitPhase::FastPath | SplitPhase::Periodic)
            });

        if removable {
            discard_operation(&mut inner, operation_id);
        }
    }

    fn handoff_to_periodic(&self, operation_id: u64) {
        let mut inner = self.inner.lock();
        let Some(operation) = inner.operations.get_mut(&operation_id) else {
            return;
        };

        if operation.phase == SplitPhase::FastPath {
            operation.phase = SplitPhase::Periodic;
        }
    }

    fn spawn_fast_path(self: &Arc<Self>, operation_id: u64, transaction_id: String) {
        let generation = {
            let mut inner = self.inner.lock();
            if !inner.active {
                return;
            }
            let Some(operation) = inner.operations.get_mut(&operation_id) else {
                return;
            };
            operation.transaction_id = Some(transaction_id.clone());
            inner.generation
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            self.abandon_operation(operation_id);
            return;
        };
        let Some(relayer) = self.relayer.lock().clone() else {
            self.abandon_operation(operation_id);
            return;
        };
        let state = Arc::clone(self);

        runtime.spawn(async move {
            for attempt in 0..FAST_PATH_MAX_ATTEMPTS {
                if attempt > 0 {
                    tokio::time::sleep(FAST_PATH_POLL_INTERVAL).await;
                }

                if state.generation() != generation {
                    return;
                }

                match tokio::time::timeout(
                    STATUS_QUERY_TIMEOUT,
                    relayer.get_transaction(&transaction_id),
                )
                .await
                {
                    Ok(Ok(transaction)) => match transaction.state {
                        RelayerTransactionState::Confirmed => {
                            state.confirm_operation(operation_id, &transaction_id);
                            return;
                        }
                        RelayerTransactionState::Failed | RelayerTransactionState::Invalid => {
                            state.abandon_operation(operation_id);
                            return;
                        }
                        _ => {}
                    },
                    Ok(Err(e)) if !e.is_retryable() => {
                        log::warn!(
                            "Split transaction {transaction_id} fast-path query failed with non-retryable error: {e}"
                        );
                        state.abandon_operation(operation_id);
                        return;
                    }
                    Ok(Err(e)) => {
                        log::debug!(
                            "Split transaction {transaction_id} fast-path query failed: {e}; retrying"
                        );
                    }
                    Err(_) => {
                        log::debug!(
                            "Split transaction {transaction_id} fast-path query timed out; retrying"
                        );
                    }
                }
            }

            if state.generation() == generation {
                state.handoff_to_periodic(operation_id);
            }
        });
    }

    fn generation(&self) -> u64 {
        self.inner.lock().generation
    }
}

/// Releases an unsubmitted split operation when submission is abandoned.
#[derive(Debug)]
pub(crate) struct SplitOperationGuard {
    state: Arc<SplitReconciliation>,
    operation_id: u64,
    armed: bool,
}

impl SplitOperationGuard {
    pub(crate) fn finish(&mut self, transaction_id: &str, state: &RelayerTransactionState) {
        self.armed = false;

        match state {
            RelayerTransactionState::Confirmed => {
                self.state
                    .confirm_operation(self.operation_id, transaction_id);
            }
            RelayerTransactionState::Failed | RelayerTransactionState::Invalid => {
                self.state.abandon_operation(self.operation_id);
            }
            _ => {
                self.state
                    .spawn_fast_path(self.operation_id, transaction_id.to_string());
            }
        }
    }
}

impl Drop for SplitOperationGuard {
    fn drop(&mut self) {
        if self.armed {
            self.state.abandon_operation(self.operation_id);
        }
    }
}

fn clear_inner(inner: &mut SplitInner) {
    inner.operations.clear();
    inner.leg_revisions.clear();
    inner.completed_transactions.clear();
    inner.commands.clear();
    inner.revision = inner.revision.saturating_add(1);
    inner.generation = inner.generation.saturating_add(1);
}

fn bump_leg_revisions(inner: &mut SplitInner, legs: impl IntoIterator<Item = InstrumentId>) {
    inner.revision = inner.revision.saturating_add(1);
    let revision = inner.revision;
    for instrument_id in legs {
        inner.leg_revisions.insert(instrument_id, revision);
    }
}

fn discard_operation(inner: &mut SplitInner, operation_id: u64) {
    let Some(operation) = inner.operations.remove(&operation_id) else {
        return;
    };

    bump_leg_revisions(
        inner,
        operation.legs.into_iter().map(|leg| leg.instrument_id),
    );
}

pub(super) async fn fetch_conditional_balances(
    http_client: &PolymarketClobHttpClient,
    signature_type: PolymarketSignatureType,
    legs: &[SplitLeg],
) -> AHashMap<InstrumentId, Decimal> {
    let mut balances = AHashMap::new();

    for leg in legs {
        let params = GetBalanceAllowanceParams {
            asset_type: Some(leg.asset_type),
            token_id: Some(leg.token_id.clone()),
            signature_type: Some(signature_type),
        };

        if let Err(e) = http_client.update_balance_allowance(params.clone()).await {
            log::warn!(
                "Failed to refresh Polymarket conditional balance for {}: {e}",
                leg.instrument_id
            );
        }

        match http_client.get_balance(params).await {
            Ok(balance) => {
                match Quantity::from_decimal_dp(balance / CONDITIONAL_SCALE, USDC_DECIMALS as u8) {
                    Ok(quantity) => {
                        balances.insert(leg.instrument_id, quantity.as_decimal());
                    }
                    Err(e) => {
                        log::warn!(
                            "Failed to parse Polymarket conditional balance for {}: {e}",
                            leg.instrument_id
                        );
                    }
                }
            }
            Err(e) => {
                log::warn!(
                    "Failed to fetch Polymarket conditional balance for {}: {e}",
                    leg.instrument_id
                );
            }
        }
    }

    balances
}

pub(super) fn explicit_conditional_quantity_report(
    account_id: AccountId,
    instrument_id: InstrumentId,
    quantity: Decimal,
    ts: UnixNanos,
) -> anyhow::Result<PositionStatusReport> {
    let (position_side, quantity) = if quantity.is_zero() {
        (PositionSide::Flat, Quantity::zero(USDC_DECIMALS as u8))
    } else {
        (
            PositionSide::Long,
            Quantity::from_decimal_dp(quantity, USDC_DECIMALS as u8)?,
        )
    };

    Ok(PositionStatusReport::new(
        account_id,
        instrument_id,
        position_side,
        quantity,
        ts,
        ts,
        None,
        None,
        None,
    ))
}

fn split_complete_payload(
    account_id: AccountId,
    condition_id: &str,
    transaction_id: &str,
    legs: &[SplitLeg],
    amount: Decimal,
) -> String {
    serde_json::json!({
        "account_id": account_id.to_string(),
        "condition_id": condition_id,
        "transaction_id": transaction_id,
        "legs": legs
            .iter()
            .map(|leg| {
                serde_json::json!({
                    "instrument_id": leg.instrument_id.to_string(),
                    "quantity_delta": amount.to_string(),
                })
            })
            .collect::<Vec<_>>(),
        "pusd_delta": (-amount).to_string(),
    })
    .to_string()
}

#[cfg(test)]
mod tests {
    use ahash::AHashSet;
    use nautilus_common::{messages::ExecutionEvent, signal::Signal};
    use nautilus_model::{
        enums::AccountType,
        identifiers::{AccountId, InstrumentId, TraderId},
        types::{Currency, Money},
    };
    use parking_lot::Mutex;
    use rust_decimal_macros::dec;

    use super::*;
    use crate::execution::collateral::AppliedBalance;

    #[tokio::test]
    async fn confirmed_split_retries_application_without_relayer_query() {
        let account_id = AccountId::from("POLYMARKET-001");
        let legs = vec![
            SplitLeg {
                instrument_id: InstrumentId::from("0xabc-1.POLYMARKET"),
                token_id: "1".to_string(),
                asset_type: AssetType::Conditional,
            },
            SplitLeg {
                instrument_id: InstrumentId::from("0xabc-2.POLYMARKET"),
                token_id: "2".to_string(),
                asset_type: AssetType::Conditional,
            },
        ];
        let mut inner = SplitInner {
            active: true,
            next_id: 1,
            revision: 1,
            ..SplitInner::default()
        };
        inner.operations.insert(
            1,
            SplitOperation {
                condition_id: "0xabc".to_string(),
                legs: legs.clone(),
                amount: dec!(2.25),
                transaction_id: Some("tx-1".to_string()),
                phase: SplitPhase::FastPath,
                last_polled_command: None,
            },
        );
        let settlement = Arc::new(SettlementRegistry::new(account_id));
        let collateral = Arc::new(Mutex::new(CollateralLocks::default()));
        let mut emitter = ExecutionEventEmitter::new(
            get_atomic_clock_realtime(),
            TraderId::from("TRADER-001"),
            account_id,
            AccountType::Cash,
            Some(Currency::pUSD()),
        );
        let (sender, mut events) = tokio::sync::mpsc::unbounded_channel();
        emitter.set_sender(sender);
        let state = SplitReconciliation {
            account_id,
            deposit_wallet: Address::ZERO,
            inner: Mutex::new(inner),
            relayer: Mutex::new(None),
            collateral_locks: Arc::clone(&collateral),
            settlement: Arc::clone(&settlement),
            emitter,
        };

        state.confirm_operation(1, "tx-1");
        {
            let inner = state.inner.lock();
            assert_eq!(inner.operations[&1].phase, SplitPhase::Confirmed);
            assert!(inner.completed_transactions.is_empty());
        }

        let covered = legs
            .iter()
            .map(|leg| leg.instrument_id)
            .collect::<AHashSet<_>>();
        state.record_report(UUID4::new(), 1, &covered, AHashSet::new());
        assert_eq!(state.inner.lock().operations[&1].legs.len(), 2);

        {
            let mut collateral = collateral.lock();
            let ticket = collateral.begin_refresh(&settlement);
            assert!(matches!(
                collateral.apply_refresh(ticket, Money::from("100 pUSD"), UnixNanos::from(1_u64),),
                Ok(AppliedBalance::Fresh(_)),
            ));
        }

        let gate = state.begin_report(UUID4::new()).await;
        {
            let inner = state.inner.lock();
            assert_eq!(inner.operations[&1].phase, SplitPhase::Completed);
            assert!(inner.completed_transactions.contains("tx-1"));
        }
        assert_eq!(
            collateral
                .lock()
                .available_for_market_buy(Money::from("100 pUSD"), &AHashSet::new())
                .unwrap(),
            dec!(97.75),
        );

        let mut account_states = 0;
        let mut signals = 0;

        while let Ok(event) = events.try_recv() {
            match event {
                ExecutionEvent::Account(_) => account_states += 1,
                ExecutionEvent::Data(data) => {
                    let signal = data
                        .data
                        .as_ref()
                        .as_any()
                        .downcast_ref::<Signal>()
                        .expect("expected split completion signal");
                    assert_eq!(signal.name.as_str(), SIGNAL_NAME);
                    signals += 1;
                }
                _ => panic!("unexpected split application event"),
            }
        }
        assert_eq!(account_states, 1);
        assert_eq!(signals, 1);

        state.record_report(gate.command_id, gate.revision, &covered, AHashSet::new());
        assert!(!state.inner.lock().operations.contains_key(&1));

        state.begin_report(UUID4::new()).await;
        assert!(events.try_recv().is_err());
    }
}
