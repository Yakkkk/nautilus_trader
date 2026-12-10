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

//! In-process Deposit Wallet position operation tracking and cache-reconciliation handoff.

mod effects;
mod neg_risk;

#[cfg(test)]
mod tests;

use std::{
    sync::{Arc, LazyLock, Weak},
    time::Duration,
};

use ahash::{AHashMap, AHashSet};
use alloy_primitives::Address;
use anyhow::Context;
use futures_util::stream::{FuturesUnordered, StreamExt};
use indexmap::IndexMap;
use nautilus_core::{UUID4, UnixNanos, collections::AtomicMap, time::get_atomic_clock_realtime};
use nautilus_live::ExecutionEventEmitter;
use nautilus_model::{
    enums::PositionSide,
    identifiers::{AccountId, InstrumentId},
    instruments::InstrumentAny,
    reports::PositionStatusReport,
    types::{AccountBalance, Money, Quantity},
};
use parking_lot::Mutex;
use rust_decimal::Decimal;
use ustr::Ustr;

pub use self::effects::FAILED_SIGNAL_NAME;
pub(crate) use self::neg_risk::ConvertGroup;
use self::{
    effects::{EffectOutcome, OperationEffect, SignalPayload},
    neg_risk::discover_convert_minted_legs,
};
use super::{
    collateral::{AppliedBalance, CollateralLocks, RefreshTicket},
    reconciliation::instrument_in_report_scope,
    reports::apply_collateral_refresh,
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

const FAST_PATH_MAX_ATTEMPTS: usize = 20;
const FAST_PATH_POLL_INTERVAL: Duration = Duration::from_secs(1);
pub(super) const STATUS_QUERY_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_RECORDED_COMMANDS: usize = 64;
const CONDITIONAL_SCALE: Decimal = Decimal::from_parts(1_000_000, 0, 0, false, 0);

type PositionReconciliationRegistry = AHashMap<(Address, AccountId), Weak<PositionReconciliation>>;

static POSITION_RECONCILIATIONS: LazyLock<Mutex<PositionReconciliationRegistry>> =
    LazyLock::new(|| Mutex::new(AHashMap::new()));

/// Cached open position quantity and weighted average open price for an instrument.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct CachedPositionSnapshot {
    pub(crate) quantity: Decimal,
    pub(crate) avg_px_open: Option<Decimal>,
}

/// Coordinates Deposit Wallet position operations with the execution client's periodic reconciliation.
#[derive(Debug)]
pub(crate) struct PositionReconciliation {
    account_id: AccountId,
    deposit_wallet: Address,
    inner: Mutex<ReconciliationInner>,
    relayer: Mutex<Option<PolymarketRelayerHttpClient>>,
    http_client: Option<PolymarketClobHttpClient>,
    signature_type: PolymarketSignatureType,
    token_instruments: Arc<AtomicMap<Ustr, InstrumentAny>>,
    load_ids: Option<Vec<InstrumentId>>,
    cached_positions: Mutex<AHashMap<InstrumentId, CachedPositionSnapshot>>,
    collateral_locks: Arc<Mutex<CollateralLocks>>,
    settlement: Arc<SettlementRegistry>,
    emitter: ExecutionEventEmitter,
}

#[derive(Debug, Default)]
struct ReconciliationInner {
    next_id: u64,
    revision: u64,
    generation: u64,
    active: bool,
    operations: AHashMap<u64, TrackedOperation>,
    leg_revisions: AHashMap<InstrumentId, u64>,
    completed_transactions: AHashSet<String>,
    failed_transactions: AHashSet<String>,
    commands: IndexMap<UUID4, CommandState>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LegRole {
    Mint,
    Burn,
}

#[derive(Clone, Debug)]
pub(super) struct TrackedLeg {
    pub(super) leg: TrackedPositionLeg,
    pub(super) role: LegRole,
}

#[derive(Clone, Debug)]
struct TrackedOperation {
    legs: Vec<TrackedLeg>,
    revision_legs: Vec<InstrumentId>,
    amount: Decimal,
    effect: OperationEffect,
    transaction_id: Option<String>,
    phase: OperationPhase,
    completed_revision: Option<u64>,
    last_polled_command: Option<UUID4>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OperationPhase {
    FastPath,
    Periodic,
    Confirmed,
    Applying,
    Completed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TrackedPositionLeg {
    pub(crate) instrument_id: InstrumentId,
    pub(crate) token_id: String,
    pub(crate) asset_type: AssetType,
}

#[derive(Debug)]
pub(crate) struct SplitRequest {
    pub(crate) condition_id: String,
    pub(crate) legs: Vec<TrackedPositionLeg>,
    pub(crate) amount: Decimal,
}

#[derive(Debug)]
pub(crate) struct MergeRequest {
    pub(crate) condition_id: String,
    pub(crate) legs: Vec<TrackedPositionLeg>,
    pub(crate) amount: Decimal,
}

#[derive(Debug)]
pub(crate) struct ConvertRequest {
    pub(crate) group: ConvertGroup,
    pub(crate) market_version: &'static str,
    pub(crate) burned_condition_ids: Vec<String>,
    pub(crate) burned_legs: Vec<TrackedPositionLeg>,
    pub(crate) amount: Decimal,
    pub(crate) pusd_credit: Decimal,
}

#[derive(Debug)]
pub(crate) enum PositionOperationRequest {
    Split(SplitRequest),
    Merge(MergeRequest),
    Convert(ConvertRequest),
}

/// Snapshot of tracked position reconciliation state when a position report collection starts.
#[derive(Clone, Debug)]
pub(super) struct PositionReportGate {
    pub(super) command_id: UUID4,
    pub(super) revision: u64,
    pub(super) legs: Vec<TrackedPositionLeg>,
}

/// Per-command reconciliation provenance used for fallback and completion validation.
#[derive(Debug)]
struct CommandState {
    revision: u64,
    synthetic_blocked: AHashSet<InstrumentId>,
}

/// Registers a position-reconciliation-enabled execution client's wallet reconciliation context.
#[expect(clippy::too_many_arguments)]
pub(super) fn register(
    account_id: AccountId,
    deposit_wallet: Address,
    http_client: Option<PolymarketClobHttpClient>,
    signature_type: PolymarketSignatureType,
    token_instruments: Arc<AtomicMap<Ustr, InstrumentAny>>,
    load_ids: Option<Vec<InstrumentId>>,
    collateral_locks: Arc<Mutex<CollateralLocks>>,
    settlement: Arc<SettlementRegistry>,
    emitter: ExecutionEventEmitter,
) -> anyhow::Result<Arc<PositionReconciliation>> {
    let key = (deposit_wallet, account_id);
    let mut registry = POSITION_RECONCILIATIONS.lock();
    ensure_registry_slot(&mut registry, account_id, deposit_wallet)?;

    let state = Arc::new(PositionReconciliation {
        account_id,
        deposit_wallet,
        inner: Mutex::new(ReconciliationInner {
            active: true,
            ..ReconciliationInner::default()
        }),
        relayer: Mutex::new(None),
        http_client,
        signature_type,
        token_instruments,
        load_ids,
        cached_positions: Mutex::new(AHashMap::new()),
        collateral_locks,
        settlement,
        emitter,
    });
    registry.insert(key, Arc::downgrade(&state));
    Ok(state)
}

fn ensure_registry_slot(
    registry: &mut PositionReconciliationRegistry,
    account_id: AccountId,
    deposit_wallet: Address,
) -> anyhow::Result<()> {
    registry.retain(|_, weak| weak.strong_count() > 0);
    if registry
        .get(&(deposit_wallet, account_id))
        .is_some_and(|weak| weak.strong_count() > 0)
    {
        anyhow::bail!(
            "position reconciliation is already active for account {account_id} and Deposit Wallet {deposit_wallet:#x}"
        );
    }
    Ok(())
}

/// Binds a position client to the configured execution account and wallet.
pub(crate) fn bind(
    deposit_wallet: Address,
    account_id: AccountId,
) -> anyhow::Result<Arc<PositionReconciliation>> {
    let state = POSITION_RECONCILIATIONS
        .lock()
        .get(&(deposit_wallet, account_id))
        .and_then(Weak::upgrade)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "position reconciliation is not active for account {account_id} and Deposit Wallet {deposit_wallet:#x}"
            )
        })?;
    anyhow::ensure!(
        state.inner.lock().active,
        "position reconciliation for account {account_id} and Deposit Wallet {deposit_wallet:#x} is stopped"
    );
    Ok(state)
}

impl PositionReconciliation {
    pub(crate) fn set_relayer(&self, relayer: PolymarketRelayerHttpClient) {
        *self.relayer.lock() = Some(relayer);
    }

    pub(super) fn clear(&self) {
        let mut inner = self.inner.lock();
        clear_inner(&mut inner);
        self.cached_positions.lock().clear();
    }

    pub(super) fn set_cached_position(
        &self,
        instrument_id: InstrumentId,
        snapshot: Option<CachedPositionSnapshot>,
    ) {
        let mut cached = self.cached_positions.lock();

        match snapshot {
            Some(snapshot) if snapshot.quantity > Decimal::ZERO => {
                cached.insert(instrument_id, snapshot);
            }
            _ => {
                cached.remove(&instrument_id);
            }
        }
    }

    pub(super) fn sync_cached_positions(
        &self,
        positions: AHashMap<InstrumentId, CachedPositionSnapshot>,
    ) {
        *self.cached_positions.lock() = positions;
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
            self.cached_positions.lock().clear();
        }

        let key = (self.deposit_wallet, self.account_id);
        let mut registry = POSITION_RECONCILIATIONS.lock();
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
        let mut registry = POSITION_RECONCILIATIONS.lock();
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

    pub(super) fn try_apply_collateral_refresh(
        &self,
        mut ticket: RefreshTicket,
        total: Money,
        now: UnixNanos,
    ) -> anyhow::Result<Option<AccountBalance>> {
        let mut locks = self.collateral_locks.lock();
        let confirmed = self.settlement.confirmed_fills();
        ticket
            .confirmed
            .retain(|trade_id| confirmed.contains(trade_id));

        match locks
            .apply_refresh(ticket, total, now)
            .context("failed to apply Polymarket balance reservations")?
        {
            AppliedBalance::Fresh(account_balance) => {
                self.emitter.try_emit_account_state(
                    vec![account_balance],
                    vec![],
                    true,
                    now,
                    None,
                )?;
                drop(confirmed);
                drop(locks);
                Ok(Some(account_balance))
            }
            AppliedBalance::Stale => Ok(None),
        }
    }

    pub(crate) fn begin_operation(
        self: &Arc<Self>,
        request: PositionOperationRequest,
    ) -> anyhow::Result<PositionOperationGuard> {
        let load_ids = self.load_ids.as_deref();
        let (tracked_legs, revision_legs, amount, effect) = match request {
            PositionOperationRequest::Split(SplitRequest {
                condition_id,
                legs,
                amount,
            }) => {
                let mut revision_legs = Vec::with_capacity(legs.len());
                let mut seen_revisions = AHashSet::with_capacity(legs.len());
                let mut tracked_legs = Vec::with_capacity(legs.len());

                for leg in &legs {
                    if seen_revisions.insert(leg.instrument_id) {
                        revision_legs.push(leg.instrument_id);
                    }

                    if instrument_in_report_scope(leg.instrument_id, None, load_ids) {
                        tracked_legs.push(TrackedLeg {
                            leg: leg.clone(),
                            role: LegRole::Mint,
                        });
                    }
                }

                let effect = OperationEffect {
                    pusd_delta: -amount,
                    signal: SignalPayload::split(self.account_id, condition_id, legs, amount),
                };
                (tracked_legs, revision_legs, amount, effect)
            }
            PositionOperationRequest::Merge(MergeRequest {
                condition_id,
                legs,
                amount,
            }) => {
                let mut revision_legs = Vec::with_capacity(legs.len());
                let mut seen_revisions = AHashSet::with_capacity(legs.len());
                let mut tracked_legs = Vec::with_capacity(legs.len());

                for leg in &legs {
                    if seen_revisions.insert(leg.instrument_id) {
                        revision_legs.push(leg.instrument_id);
                    }

                    if instrument_in_report_scope(leg.instrument_id, None, load_ids) {
                        tracked_legs.push(TrackedLeg {
                            leg: leg.clone(),
                            role: LegRole::Burn,
                        });
                    }
                }

                let effect = OperationEffect {
                    pusd_delta: amount,
                    signal: SignalPayload::merge(self.account_id, condition_id, legs, amount),
                };
                (tracked_legs, revision_legs, amount, effect)
            }
            PositionOperationRequest::Convert(ConvertRequest {
                group,
                market_version,
                burned_condition_ids,
                burned_legs,
                amount,
                pusd_credit,
            }) => {
                let group_id = group.group_id();
                let minted_legs =
                    discover_convert_minted_legs(&self.token_instruments, load_ids, &group);
                let mut tracked_legs = Vec::with_capacity(burned_legs.len() + minted_legs.len());
                let mut revision_legs = Vec::with_capacity(burned_legs.len() + minted_legs.len());
                let mut seen_revisions =
                    AHashSet::with_capacity(burned_legs.len() + minted_legs.len());

                for leg in &burned_legs {
                    if seen_revisions.insert(leg.instrument_id) {
                        revision_legs.push(leg.instrument_id);
                    }

                    if instrument_in_report_scope(leg.instrument_id, None, load_ids) {
                        tracked_legs.push(TrackedLeg {
                            leg: leg.clone(),
                            role: LegRole::Burn,
                        });
                    }
                }

                for leg in &minted_legs {
                    if seen_revisions.insert(leg.instrument_id) {
                        revision_legs.push(leg.instrument_id);
                    }
                    tracked_legs.push(TrackedLeg {
                        leg: leg.clone(),
                        role: LegRole::Mint,
                    });
                }

                let effect = OperationEffect {
                    pusd_delta: pusd_credit,
                    signal: SignalPayload::convert(
                        self.account_id,
                        group_id,
                        market_version,
                        burned_condition_ids,
                        burned_legs,
                        minted_legs,
                        amount,
                        pusd_credit,
                    ),
                };
                (tracked_legs, revision_legs, amount, effect)
            }
        };

        let mut inner = self.inner.lock();
        anyhow::ensure!(
            inner.active,
            "position reconciliation is stopped for account {}",
            self.account_id
        );
        inner.next_id = inner.next_id.saturating_add(1);
        let operation_id = inner.next_id;
        bump_leg_revisions(&mut inner, revision_legs.iter().copied());
        inner.operations.insert(
            operation_id,
            TrackedOperation {
                legs: tracked_legs,
                revision_legs,
                amount,
                effect,
                transaction_id: None,
                phase: OperationPhase::FastPath,
                completed_revision: None,
                last_polled_command: None,
            },
        );

        Ok(PositionOperationGuard {
            state: Arc::clone(self),
            operation_id,
            armed: true,
        })
    }

    /// Polls handed-off pending transactions.
    ///
    /// Every transaction ID and command ID pair is queried at most once. Confirmed operations are
    /// never queried again; a local application that could not be completed is retried here.
    pub(super) async fn begin_report(&self, command_id: UUID4) -> PositionReportGate {
        self.retry_confirmed_operations().await;

        let targets = {
            let mut inner = self.inner.lock();
            let mut targets = Vec::new();
            let mut seen = AHashSet::new();

            for operation in inner.operations.values_mut() {
                let Some(transaction_id) = operation.transaction_id.clone() else {
                    continue;
                };

                if operation.phase != OperationPhase::Periodic {
                    continue;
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
                            self.confirm_transaction(&transaction_id).await;
                        }
                        RelayerTransactionState::Failed | RelayerTransactionState::Invalid => {
                            self.fail_transaction_with_signal(
                                &transaction_id,
                                transaction.state.as_str(),
                                transaction.error_msg.as_deref(),
                            );
                        }
                        _ => {}
                    },
                    Ok(Err(e)) if !e.is_retryable() => {
                        log::warn!(
                            "Position transaction {transaction_id} status query failed with non-retryable error: {e}"
                        );
                        let error_msg = e.to_string();
                        self.fail_transaction_with_signal(
                            &transaction_id,
                            "QUERY_ERROR",
                            Some(&error_msg),
                        );
                    }
                    Ok(Err(e)) => {
                        log::debug!(
                            "Position transaction {transaction_id} status query failed: {e}; deferring"
                        );
                    }
                    Err(_) => {
                        log::debug!(
                            "Position transaction {transaction_id} status query timed out; deferring"
                        );
                    }
                }
            }
        }

        let inner = self.inner.lock();
        let legs = inner
            .operations
            .values()
            .filter(|operation| operation.phase == OperationPhase::Completed)
            .flat_map(|operation| operation.legs.iter())
            .fold(IndexMap::new(), |mut legs, tracked| {
                legs.entry(tracked.leg.instrument_id)
                    .or_insert_with(|| tracked.leg.clone());
                legs
            })
            .into_values()
            .collect();
        PositionReportGate {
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
            if operation.phase == OperationPhase::Completed
                && operation
                    .completed_revision
                    .is_some_and(|completed_rev| revision >= completed_rev)
            {
                operation
                    .legs
                    .retain(|tracked| !covered_legs.contains(&tracked.leg.instrument_id));
            }
        }
        inner.operations.retain(|_, operation| {
            operation.phase != OperationPhase::Completed || !operation.legs.is_empty()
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
        if inner.operations.values().any(|operation| {
            operation.phase != OperationPhase::Completed
                && operation.revision_legs.contains(&instrument_id)
        }) {
            return false;
        }

        let Some(command) = inner.commands.get(&command_id) else {
            return false;
        };

        !command.synthetic_blocked.contains(&instrument_id)
            && inner
                .leg_revisions
                .get(&instrument_id)
                .is_none_or(|revision| *revision <= command.revision)
    }

    async fn confirm_operation(&self, operation_id: u64, transaction_id: &str) {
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
                    OperationPhase::Confirmed
                        | OperationPhase::Applying
                        | OperationPhase::Completed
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
                target.phase = OperationPhase::Confirmed;
                target.transaction_id = Some(transaction_id.to_string());
                target.revision_legs.clone()
            };
            bump_leg_revisions(&mut inner, leg_ids);

            if target_id != operation_id {
                discard_operation(&mut inner, operation_id);
            }

            target_id
        };

        self.apply_confirmed_operation(target_id).await;
    }

    async fn retry_confirmed_operations(&self) {
        let pending = {
            let inner = self.inner.lock();
            inner
                .operations
                .iter()
                .filter_map(|(operation_id, operation)| {
                    (operation.phase == OperationPhase::Confirmed).then_some(*operation_id)
                })
                .collect::<Vec<_>>()
        };

        for operation_id in pending {
            self.apply_confirmed_operation(operation_id).await;
        }
    }

    async fn apply_confirmed_operation(&self, operation_id: u64) {
        let (generation, transaction_id, tracked_legs, amount, effect) = {
            let mut inner = self.inner.lock();
            let generation = inner.generation;
            let Some(operation) = inner.operations.get_mut(&operation_id) else {
                return;
            };

            if operation.phase != OperationPhase::Confirmed {
                return;
            }
            let Some(transaction_id) = operation.transaction_id.clone() else {
                return;
            };
            operation.phase = OperationPhase::Applying;
            (
                generation,
                transaction_id,
                operation.legs.clone(),
                operation.amount,
                operation.effect.clone(),
            )
        };

        let result = self
            .execute_effect(generation, &transaction_id, &tracked_legs, amount, &effect)
            .await;

        match result {
            Ok(EffectOutcome::Applied) => {
                let mut inner = self.inner.lock();
                if inner.generation != generation {
                    return;
                }

                let revision_legs = inner
                    .operations
                    .get(&operation_id)
                    .map(|operation| operation.revision_legs.clone());

                if let Some(revision_legs) = revision_legs {
                    bump_leg_revisions(&mut inner, revision_legs);
                }

                let completed_revision = inner.revision;
                if let Some(operation) = inner.operations.get_mut(&operation_id) {
                    operation.phase = OperationPhase::Completed;
                    operation.completed_revision = Some(completed_revision);
                }
                inner.completed_transactions.insert(transaction_id);
            }
            Ok(EffectOutcome::StaleGeneration) => {}
            Err(e) => {
                log::error!(
                    "Position transaction {transaction_id} confirmed but pre-signal application failed: {e}; retrying on the next position report"
                );
                let mut inner = self.inner.lock();
                if inner.generation == generation
                    && let Some(operation) = inner.operations.get_mut(&operation_id)
                    && operation.phase == OperationPhase::Applying
                {
                    operation.phase = OperationPhase::Confirmed;
                }
            }
        }
    }

    async fn confirm_transaction(&self, transaction_id: &str) {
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
            self.confirm_operation(operation_id, transaction_id).await;
        }
    }

    fn fail_operation_with_signal(
        &self,
        operation_id: u64,
        transaction_id: &str,
        status: &str,
        error_msg: Option<&str>,
    ) {
        let payload = {
            let mut inner = self.inner.lock();
            let removable = inner
                .operations
                .get(&operation_id)
                .is_some_and(|operation| {
                    matches!(
                        operation.phase,
                        OperationPhase::FastPath | OperationPhase::Periodic
                    )
                });

            if !removable {
                return;
            }

            let Some(operation) = inner.operations.remove(&operation_id) else {
                return;
            };
            bump_leg_revisions(&mut inner, operation.revision_legs);

            if inner.completed_transactions.contains(transaction_id)
                || !inner.failed_transactions.insert(transaction_id.to_string())
            {
                None
            } else {
                Some(
                    operation
                        .effect
                        .signal
                        .render_failure(transaction_id, status, error_msg),
                )
            }
        };

        if let Some(payload) = payload {
            let now = get_atomic_clock_realtime().get_time_ns();
            if let Err(e) = self.emit_signal(FAILED_SIGNAL_NAME, payload, now) {
                log::warn!(
                    "Failed to emit {FAILED_SIGNAL_NAME} signal for transaction {transaction_id}: {e}"
                );
            }
        }
    }

    fn fail_transaction_with_signal(
        &self,
        transaction_id: &str,
        status: &str,
        error_msg: Option<&str>,
    ) {
        let payload = {
            let mut inner = self.inner.lock();
            let operation_ids = inner
                .operations
                .iter()
                .filter(|(_, operation)| {
                    operation.transaction_id.as_deref() == Some(transaction_id)
                        && matches!(
                            operation.phase,
                            OperationPhase::FastPath | OperationPhase::Periodic
                        )
                })
                .map(|(operation_id, _)| *operation_id)
                .collect::<Vec<_>>();

            let mut rendered = None;

            for operation_id in operation_ids {
                if let Some(operation) = inner.operations.remove(&operation_id) {
                    bump_leg_revisions(&mut inner, operation.revision_legs);

                    if rendered.is_none() {
                        rendered = Some(operation.effect.signal.render_failure(
                            transaction_id,
                            status,
                            error_msg,
                        ));
                    }
                }
            }

            if rendered.is_some()
                && !inner.completed_transactions.contains(transaction_id)
                && inner.failed_transactions.insert(transaction_id.to_string())
            {
                rendered
            } else {
                None
            }
        };

        if let Some(payload) = payload {
            let now = get_atomic_clock_realtime().get_time_ns();
            if let Err(e) = self.emit_signal(FAILED_SIGNAL_NAME, payload, now) {
                log::warn!(
                    "Failed to emit {FAILED_SIGNAL_NAME} signal for transaction {transaction_id}: {e}"
                );
            }
        }
    }

    fn abandon_operation(&self, operation_id: u64) {
        let mut inner = self.inner.lock();
        let removable = inner
            .operations
            .get(&operation_id)
            .is_some_and(|operation| {
                matches!(
                    operation.phase,
                    OperationPhase::FastPath | OperationPhase::Periodic
                )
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

        if operation.phase == OperationPhase::FastPath {
            operation.phase = OperationPhase::Periodic;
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
                            state.confirm_operation(operation_id, &transaction_id).await;
                            return;
                        }
                        RelayerTransactionState::Failed | RelayerTransactionState::Invalid => {
                            state.fail_operation_with_signal(
                                operation_id,
                                &transaction_id,
                                transaction.state.as_str(),
                                transaction.error_msg.as_deref(),
                            );
                            return;
                        }
                        _ => {}
                    },
                    Ok(Err(e)) if !e.is_retryable() => {
                        log::warn!(
                            "Position transaction {transaction_id} fast-path query failed with non-retryable error: {e}"
                        );
                        let error_msg = e.to_string();
                        state.fail_operation_with_signal(
                            operation_id,
                            &transaction_id,
                            "QUERY_ERROR",
                            Some(&error_msg),
                        );
                        return;
                    }
                    Ok(Err(e)) => {
                        log::debug!(
                            "Position transaction {transaction_id} fast-path query failed: {e}; retrying"
                        );
                    }
                    Err(_) => {
                        log::debug!(
                            "Position transaction {transaction_id} fast-path query timed out; retrying"
                        );
                    }
                }
            }

            if state.generation() == generation {
                state.handoff_to_periodic(operation_id);
            }
        });
    }

    pub(super) fn generation(&self) -> u64 {
        self.inner.lock().generation
    }
}

/// Releases an unsubmitted position operation when submission is abandoned.
#[derive(Debug)]
pub(crate) struct PositionOperationGuard {
    state: Arc<PositionReconciliation>,
    operation_id: u64,
    armed: bool,
}

impl PositionOperationGuard {
    pub(crate) async fn finish(
        &mut self,
        transaction_id: &str,
        state: &RelayerTransactionState,
        error_msg: Option<&str>,
    ) {
        self.armed = false;

        match state {
            RelayerTransactionState::Confirmed => {
                self.state
                    .confirm_operation(self.operation_id, transaction_id)
                    .await;
            }
            RelayerTransactionState::Failed | RelayerTransactionState::Invalid => {
                self.state.fail_operation_with_signal(
                    self.operation_id,
                    transaction_id,
                    state.as_str(),
                    error_msg,
                );
            }
            _ => {
                self.state
                    .spawn_fast_path(self.operation_id, transaction_id.to_string());
            }
        }
    }
}

impl Drop for PositionOperationGuard {
    fn drop(&mut self) {
        if self.armed {
            self.state.abandon_operation(self.operation_id);
        }
    }
}

fn clear_inner(inner: &mut ReconciliationInner) {
    inner.operations.clear();
    inner.leg_revisions.clear();
    inner.completed_transactions.clear();
    inner.failed_transactions.clear();
    inner.commands.clear();
    inner.revision = inner.revision.saturating_add(1);
    inner.generation = inner.generation.saturating_add(1);
}

fn bump_leg_revisions(
    inner: &mut ReconciliationInner,
    legs: impl IntoIterator<Item = InstrumentId>,
) {
    inner.revision = inner.revision.saturating_add(1);
    let revision = inner.revision;
    for instrument_id in legs {
        inner.leg_revisions.insert(instrument_id, revision);
    }
}

fn discard_operation(inner: &mut ReconciliationInner, operation_id: u64) {
    let Some(operation) = inner.operations.remove(&operation_id) else {
        return;
    };

    bump_leg_revisions(inner, operation.revision_legs);
}

pub(super) async fn fetch_conditional_balances(
    http_client: &PolymarketClobHttpClient,
    signature_type: PolymarketSignatureType,
    legs: &[TrackedPositionLeg],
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
