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

//! Declarative post-confirmation effects and unified CLOB pre-signal execution pipeline.

use std::sync::Arc;

use ahash::{AHashMap, AHashSet};
use anyhow::Context;
use aws_lc_rs::digest::{Context as DigestContext, SHA1_FOR_LEGACY_USE_ONLY};
use futures_util::stream::{FuturesUnordered, StreamExt};
use nautilus_common::{messages::ExecutionReport, signal::Signal};
use nautilus_core::{UnixNanos, string::conversions::title_case, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::{CustomData, DataType},
    enums::{LiquiditySide, OrderSide},
    identifiers::{AccountId, InstrumentId, TradeId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    reports::FillReport,
    types::{Money, Price, Quantity},
};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use rust_decimal_macros::dec;
use ustr::Ustr;
use uuid::Uuid;

use super::{
    CachedPositionSnapshot, LegRole, PositionReconciliation, STATUS_QUERY_TIMEOUT, TrackedLeg,
    TrackedPositionLeg,
};
use crate::{
    execution::{
        collateral::RefreshTicket, parse::parse_balance_allowance,
        reconciliation::instrument_in_report_scope, reports::get_pusd_currency,
    },
    http::{
        clob::PolymarketClobHttpClient,
        query::{AssetType, GetBalanceAllowanceParams},
    },
};

pub(super) const SPLIT_SIGNAL_NAME: &str = "polymarket_split_complete";
pub(super) const MERGE_SIGNAL_NAME: &str = "polymarket_merge_complete";
pub(super) const CONVERT_SIGNAL_NAME: &str = "polymarket_convert_complete";

/// Signal name emitted when a submitted position operation fails terminally.
pub const FAILED_SIGNAL_NAME: &str = "polymarket_position_op_failed";

/// RFC 4122 OID namespace (`6ba7b812-9dad-11d1-80b4-00c04fd430c8`).
const UUID_NAMESPACE_OID: [u8; 16] = [
    0x6b, 0xa7, 0xb8, 0x12, 0x9d, 0xad, 0x11, 0xd1, 0x80, 0xb4, 0x00, 0xc0, 0x4f, 0xd4, 0x30, 0xc8,
];

/// Outcome of executing a confirmed position operation effect.
#[derive(Debug)]
pub(super) enum EffectOutcome {
    Applied,
    StaleGeneration,
}

struct ProjectedFill {
    report: FillReport,
    target_qty: Decimal,
    updated_avg_px: Option<Decimal>,
}

/// Signal metadata and JSON payload renderer for a confirmed position operation.
#[derive(Clone, Debug)]
pub(super) struct SignalPayload {
    name: &'static str,
    kind: SignalPayloadKind,
}

#[derive(Clone, Debug)]
enum SignalPayloadKind {
    Split {
        account_id: AccountId,
        condition_id: String,
        legs: Vec<TrackedPositionLeg>,
        amount: Decimal,
    },
    Merge {
        account_id: AccountId,
        condition_id: String,
        legs: Vec<TrackedPositionLeg>,
        amount: Decimal,
    },
    Convert {
        account_id: AccountId,
        group_id: String,
        market_version: &'static str,
        burned_condition_ids: Vec<String>,
        burned_legs: Vec<TrackedPositionLeg>,
        minted_legs: Vec<TrackedPositionLeg>,
        amount: Decimal,
        pusd_credit: Decimal,
    },
}

impl SignalPayload {
    pub(super) fn split(
        account_id: AccountId,
        condition_id: String,
        legs: Vec<TrackedPositionLeg>,
        amount: Decimal,
    ) -> Self {
        Self {
            name: SPLIT_SIGNAL_NAME,
            kind: SignalPayloadKind::Split {
                account_id,
                condition_id,
                legs,
                amount,
            },
        }
    }

    pub(super) fn merge(
        account_id: AccountId,
        condition_id: String,
        legs: Vec<TrackedPositionLeg>,
        amount: Decimal,
    ) -> Self {
        Self {
            name: MERGE_SIGNAL_NAME,
            kind: SignalPayloadKind::Merge {
                account_id,
                condition_id,
                legs,
                amount,
            },
        }
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) fn convert(
        account_id: AccountId,
        group_id: String,
        market_version: &'static str,
        burned_condition_ids: Vec<String>,
        burned_legs: Vec<TrackedPositionLeg>,
        minted_legs: Vec<TrackedPositionLeg>,
        amount: Decimal,
        pusd_credit: Decimal,
    ) -> Self {
        Self {
            name: CONVERT_SIGNAL_NAME,
            kind: SignalPayloadKind::Convert {
                account_id,
                group_id,
                market_version,
                burned_condition_ids,
                burned_legs,
                minted_legs,
                amount,
                pusd_credit,
            },
        }
    }

    pub(super) const fn name(&self) -> &'static str {
        self.name
    }

    pub(super) fn render(&self, transaction_id: &str) -> String {
        match &self.kind {
            SignalPayloadKind::Split {
                account_id,
                condition_id,
                legs,
                amount,
            } => serde_json::json!({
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
                "pusd_delta": (-*amount).to_string(),
            })
            .to_string(),
            SignalPayloadKind::Merge {
                account_id,
                condition_id,
                legs,
                amount,
            } => serde_json::json!({
                "account_id": account_id.to_string(),
                "condition_id": condition_id,
                "transaction_id": transaction_id,
                "legs": legs
                    .iter()
                    .map(|leg| {
                        serde_json::json!({
                            "instrument_id": leg.instrument_id.to_string(),
                            "quantity_delta": (-*amount).to_string(),
                        })
                    })
                    .collect::<Vec<_>>(),
                "pusd_delta": amount.to_string(),
            })
            .to_string(),
            SignalPayloadKind::Convert {
                account_id,
                group_id,
                burned_legs,
                minted_legs,
                amount,
                pusd_credit,
                ..
            } => serde_json::json!({
                "account_id": account_id.to_string(),
                "group_id": group_id,
                "transaction_id": transaction_id,
                "burned_legs": burned_legs
                    .iter()
                    .map(|leg| {
                        serde_json::json!({
                            "instrument_id": leg.instrument_id.to_string(),
                            "quantity_delta": (-*amount).to_string(),
                        })
                    })
                    .collect::<Vec<_>>(),
                "minted_legs": minted_legs
                    .iter()
                    .map(|leg| {
                        serde_json::json!({
                            "instrument_id": leg.instrument_id.to_string(),
                            "quantity_delta": amount.to_string(),
                        })
                    })
                    .collect::<Vec<_>>(),
                "pusd_delta": pusd_credit.to_string(),
            })
            .to_string(),
        }
    }

    pub(super) fn render_failure(
        &self,
        transaction_id: &str,
        status: &str,
        error_msg: Option<&str>,
    ) -> String {
        match &self.kind {
            SignalPayloadKind::Split {
                account_id,
                condition_id,
                amount,
                ..
            } => serde_json::json!({
                "account_id": account_id.to_string(),
                "operation": "split",
                "transaction_id": transaction_id,
                "status": status,
                "error_msg": error_msg,
                "condition_id": condition_id,
                "market_version": serde_json::Value::Null,
                "group_id": serde_json::Value::Null,
                "burned_condition_ids": serde_json::Value::Null,
                "amount": amount.to_string(),
            })
            .to_string(),
            SignalPayloadKind::Merge {
                account_id,
                condition_id,
                amount,
                ..
            } => serde_json::json!({
                "account_id": account_id.to_string(),
                "operation": "merge",
                "transaction_id": transaction_id,
                "status": status,
                "error_msg": error_msg,
                "condition_id": condition_id,
                "market_version": serde_json::Value::Null,
                "group_id": serde_json::Value::Null,
                "burned_condition_ids": serde_json::Value::Null,
                "amount": amount.to_string(),
            })
            .to_string(),
            SignalPayloadKind::Convert {
                account_id,
                group_id,
                market_version,
                burned_condition_ids,
                amount,
                ..
            } => serde_json::json!({
                "account_id": account_id.to_string(),
                "operation": "convert",
                "transaction_id": transaction_id,
                "status": status,
                "error_msg": error_msg,
                "condition_id": serde_json::Value::Null,
                "market_version": market_version,
                "group_id": group_id,
                "burned_condition_ids": burned_condition_ids,
                "amount": amount.to_string(),
            })
            .to_string(),
        }
    }
}

/// Declarative post-confirmation collateral and completion signal actions.
#[derive(Clone, Debug)]
pub(super) struct OperationEffect {
    pub(super) pusd_delta: Decimal,
    pub(super) signal: SignalPayload,
}

impl PositionReconciliation {
    pub(super) async fn execute_effect(
        &self,
        generation: u64,
        transaction_id: &str,
        tracked_legs: &[TrackedLeg],
        amount: Decimal,
        effect: &OperationEffect,
    ) -> anyhow::Result<EffectOutcome> {
        let load_ids = self.load_ids.as_deref();
        let mut seen = AHashSet::with_capacity(tracked_legs.len());
        let in_scope_tracked = tracked_legs
            .iter()
            .filter(|tracked| {
                instrument_in_report_scope(tracked.leg.instrument_id, None, load_ids)
                    && seen.insert(tracked.leg.instrument_id)
            })
            .collect::<Vec<_>>();

        let collateral_refresh = if let Some(http_client) = &self.http_client {
            let in_scope_legs = in_scope_tracked
                .iter()
                .map(|tracked| tracked.leg.clone())
                .collect::<Vec<_>>();

            if effect.pusd_delta > Decimal::ZERO {
                let ((), refresh) = tokio::try_join!(
                    self.refresh_clob_balances(http_client, &in_scope_legs),
                    self.fetch_confirmed_collateral(http_client),
                )?;
                Some(refresh)
            } else {
                self.refresh_clob_balances(http_client, &in_scope_legs)
                    .await?;
                None
            }
        } else {
            None
        };

        if self.generation() != generation {
            return Ok(EffectOutcome::StaleGeneration);
        }

        let mut now = get_atomic_clock_realtime().get_time_ns();
        let mut fills =
            self.build_projected_fills(transaction_id, &in_scope_tracked, amount, effect, now)?;
        let payload = effect.signal.render(transaction_id);

        if let (Some(http_client), Some((ticket, total))) = (&self.http_client, collateral_refresh)
            && self
                .try_apply_collateral_refresh(ticket, total, now)?
                .is_none()
        {
            log::debug!(
                "Position collateral refresh superseded by concurrent refresh; retrying once"
            );

            if self.generation() != generation {
                return Ok(EffectOutcome::StaleGeneration);
            }

            let (retry_ticket, retry_total) = self.fetch_confirmed_collateral(http_client).await?;

            if self.generation() != generation {
                return Ok(EffectOutcome::StaleGeneration);
            }

            now = get_atomic_clock_realtime().get_time_ns();
            fills =
                self.build_projected_fills(transaction_id, &in_scope_tracked, amount, effect, now)?;

            if self
                .try_apply_collateral_refresh(retry_ticket, retry_total, now)?
                .is_none()
            {
                anyhow::bail!("Polymarket collateral refresh remained superseded after retry");
            }
        }

        if effect.pusd_delta < Decimal::ZERO {
            let amount_money = Money::from_decimal(-effect.pusd_delta, get_pusd_currency())?;
            let mut locks = self.collateral_locks.lock();
            locks
                .apply_position_debit(amount_money, |balance| {
                    self.emitter
                        .try_emit_account_state(vec![*balance], vec![], true, now, None)?;

                    for fill in &fills {
                        self.emitter
                            .try_send_execution_report(ExecutionReport::Fill(Box::new(
                                fill.report.clone(),
                            )))?;
                    }

                    self.emit_signal(effect.signal.name(), payload, now)
                })?
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "remote collateral total is not available for the position debit projection"
                    )
                })?;
            drop(locks);
        } else {
            for fill in &fills {
                self.emitter
                    .try_send_execution_report(ExecutionReport::Fill(Box::new(
                        fill.report.clone(),
                    )))?;
            }

            self.emit_signal(effect.signal.name(), payload, now)?;
        }

        for fill in fills {
            let instrument_id = fill.report.instrument_id;
            let snapshot = (fill.target_qty > Decimal::ZERO).then_some(CachedPositionSnapshot {
                quantity: fill.target_qty,
                avg_px_open: fill.updated_avg_px,
            });
            self.set_cached_position(instrument_id, snapshot);
        }

        Ok(EffectOutcome::Applied)
    }

    async fn fetch_confirmed_collateral(
        &self,
        http_client: &PolymarketClobHttpClient,
    ) -> anyhow::Result<(RefreshTicket, Money)> {
        // Snapshot confirmed fills before asking CLOB to re-read chain state so fills that confirm
        // while the CLOB refresh is in flight cannot be released against a pre-debit balance read.
        let (ticket, _) = self.begin_collateral_refresh();
        let collateral_params = GetBalanceAllowanceParams {
            asset_type: Some(AssetType::Collateral),
            token_id: None,
            signature_type: Some(self.signature_type),
        };

        match tokio::time::timeout(
            STATUS_QUERY_TIMEOUT,
            http_client.update_balance_allowance(collateral_params.clone()),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                anyhow::bail!("failed to refresh Polymarket collateral balance: {e}");
            }
            Err(_) => {
                anyhow::bail!("timed out refreshing Polymarket collateral balance");
            }
        }

        let raw_total = tokio::time::timeout(
            STATUS_QUERY_TIMEOUT,
            http_client.get_balance(collateral_params),
        )
        .await
        .map_err(|_| {
            anyhow::anyhow!("timed out fetching Polymarket collateral after position operation")
        })?
        .context("failed to fetch Polymarket collateral after position operation")?;

        let account_balance = parse_balance_allowance(raw_total, get_pusd_currency())
            .context("failed to parse Polymarket collateral balance after position operation")?;
        Ok((ticket, account_balance.total))
    }

    fn build_projected_fills(
        &self,
        transaction_id: &str,
        in_scope_tracked: &[&TrackedLeg],
        amount: Decimal,
        effect: &OperationEffect,
        now: UnixNanos,
    ) -> anyhow::Result<Vec<ProjectedFill>> {
        let instruments = self.token_instruments.load();
        let cached = self.cached_positions.lock().clone();
        let mut fills = Vec::new();

        for tracked in in_scope_tracked {
            let id = tracked.leg.instrument_id;
            let Some(instrument) = lookup_instrument(&instruments, &tracked.leg.token_id, id)
            else {
                continue;
            };

            let current_snapshot = cached.get(&id).copied();
            let current_qty = current_snapshot.map_or(Decimal::ZERO, |s| s.quantity);
            let size_precision = instrument.size_precision();

            let (order_side, qty, target_qty) = match tracked.role {
                LegRole::Mint => {
                    if amount <= Decimal::ZERO {
                        continue;
                    }
                    let qty = Quantity::from_decimal_dp(amount, size_precision)?;
                    if qty.is_zero() {
                        continue;
                    }
                    (OrderSide::Buy, qty, current_qty + qty.as_decimal())
                }
                LegRole::Burn => {
                    let sell_qty = amount.min(current_qty);
                    if sell_qty <= Decimal::ZERO {
                        continue;
                    }
                    let qty = Quantity::from_decimal_dp(sell_qty, size_precision)?;
                    if qty.is_zero() {
                        continue;
                    }
                    (
                        OrderSide::Sell,
                        qty,
                        (current_qty - qty.as_decimal()).max(Decimal::ZERO),
                    )
                }
            };

            let price_precision = instrument.price_precision();
            let raw_px = projection_fill_price(
                &effect.signal.kind,
                tracked.role,
                order_side,
                id,
                price_precision,
                &cached,
            );
            let last_px = Price::from_decimal_dp(raw_px, price_precision)?;

            let trade_id =
                position_operation_trade_id(self.account_id, transaction_id, id, order_side);
            let venue_order_id =
                position_operation_venue_order_id(self.account_id, transaction_id, id, order_side);

            let report = FillReport::new(
                self.account_id,
                id,
                venue_order_id,
                trade_id,
                order_side,
                qty,
                last_px,
                Money::zero(get_pusd_currency()),
                LiquiditySide::NoLiquiditySide,
                None,
                None,
                now,
                now,
                None,
            );

            let updated_avg_px = if target_qty <= Decimal::ZERO {
                None
            } else if order_side == OrderSide::Buy {
                let fill_qty = qty.as_decimal();
                let fill_px = last_px.as_decimal();
                if current_qty > Decimal::ZERO
                    && let Some(prev_avg) = current_snapshot.and_then(|s| s.avg_px_open)
                {
                    Some((current_qty * prev_avg + fill_qty * fill_px) / (current_qty + fill_qty))
                } else {
                    Some(fill_px)
                }
            } else {
                current_snapshot
                    .and_then(|s| s.avg_px_open)
                    .or(Some(last_px.as_decimal()))
            };

            fills.push(ProjectedFill {
                report,
                target_qty,
                updated_avg_px,
            });
        }

        Ok(fills)
    }

    pub(super) fn emit_signal(
        &self,
        name: &str,
        value: String,
        now: UnixNanos,
    ) -> anyhow::Result<()> {
        let signal = Signal::new(Ustr::from(name), value, now, now);
        let data_type = DataType::new(&format!("Signal{}", title_case(name)), None, None);
        self.emitter
            .try_send_custom_data(CustomData::new(Arc::new(signal), data_type))
    }

    async fn refresh_clob_balances(
        &self,
        http_client: &PolymarketClobHttpClient,
        legs: &[TrackedPositionLeg],
    ) -> anyhow::Result<()> {
        let mut seen = AHashSet::new();
        let mut updates = Vec::with_capacity(legs.len());

        for leg in legs {
            if !seen.insert(leg.instrument_id) {
                continue;
            }
            updates.push((
                GetBalanceAllowanceParams {
                    asset_type: Some(leg.asset_type),
                    token_id: Some(leg.token_id.clone()),
                    signature_type: Some(self.signature_type),
                },
                format!("conditional balance for {}", leg.instrument_id),
            ));
        }

        if updates.is_empty() {
            return Ok(());
        }

        let mut requests = FuturesUnordered::new();

        for (params, label) in updates {
            let http_client = http_client.clone();
            requests.push(async move {
                match tokio::time::timeout(
                    STATUS_QUERY_TIMEOUT,
                    http_client.update_balance_allowance(params),
                )
                .await
                {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(e)) => {
                        anyhow::bail!("failed to refresh Polymarket {label}: {e}");
                    }
                    Err(_) => {
                        anyhow::bail!("timed out refreshing Polymarket {label}");
                    }
                }
            });
        }

        while let Some(result) = requests.next().await {
            result?;
        }

        Ok(())
    }
}

fn lookup_instrument<'a>(
    instruments: &'a AHashMap<Ustr, InstrumentAny>,
    token_id: &str,
    instrument_id: InstrumentId,
) -> Option<&'a InstrumentAny> {
    instruments
        .get(&Ustr::from(token_id))
        .or_else(|| instruments.values().find(|inst| inst.id() == instrument_id))
}

fn projection_fill_price(
    kind: &SignalPayloadKind,
    role: LegRole,
    order_side: OrderSide,
    instrument_id: InstrumentId,
    price_precision: u8,
    cached: &AHashMap<InstrumentId, CachedPositionSnapshot>,
) -> Decimal {
    match (kind, role, order_side) {
        (SignalPayloadKind::Split { .. }, _, OrderSide::Buy) => dec!(0.5),
        (SignalPayloadKind::Split { .. }, _, _) => cached
            .get(&instrument_id)
            .and_then(|s| s.avg_px_open)
            .unwrap_or(dec!(0.5))
            .clamp(Decimal::ZERO, Decimal::ONE),
        (SignalPayloadKind::Merge { .. }, _, _) => dec!(0.5),
        (
            SignalPayloadKind::Convert {
                burned_legs,
                minted_legs,
                amount,
                pusd_credit,
                ..
            },
            LegRole::Mint,
            OrderSide::Buy,
        ) => {
            if burned_legs.iter().all(|b| {
                cached
                    .get(&b.instrument_id)
                    .and_then(|s| s.avg_px_open)
                    .is_none()
            }) {
                dec!(0.5)
            } else {
                let burned_cost_per_share: Decimal = burned_legs
                    .iter()
                    .map(|b| {
                        cached
                            .get(&b.instrument_id)
                            .and_then(|s| s.avg_px_open)
                            .unwrap_or(dec!(0.5))
                    })
                    .sum();
                let pusd_credit_per_share = if *amount > Decimal::ZERO {
                    *pusd_credit / *amount
                } else {
                    Decimal::ZERO
                };
                let minted_count = minted_legs.len().max(1);
                let residual = (burned_cost_per_share - pusd_credit_per_share)
                    .clamp(Decimal::ZERO, Decimal::from(minted_count));
                let scale = 10_i128.pow(u32::from(price_precision));
                let total_units = (residual * Decimal::from(scale))
                    .round()
                    .to_i128()
                    .unwrap_or(0);
                let m_i128 = minted_count as i128;
                let base_units = total_units / m_i128;
                let rem_units = total_units % m_i128;
                let mint_idx = minted_legs
                    .iter()
                    .position(|leg| leg.instrument_id == instrument_id)
                    .unwrap_or(0) as i128;
                let leg_units = if mint_idx < rem_units {
                    base_units + 1
                } else {
                    base_units
                };
                (Decimal::from(leg_units) / Decimal::from(scale)).clamp(Decimal::ZERO, Decimal::ONE)
            }
        }
        (SignalPayloadKind::Convert { .. }, _, _) => cached
            .get(&instrument_id)
            .and_then(|s| s.avg_px_open)
            .unwrap_or(dec!(0.5))
            .clamp(Decimal::ZERO, Decimal::ONE),
    }
}

pub(super) fn position_operation_trade_id(
    account_id: AccountId,
    transaction_id: &str,
    instrument_id: InstrumentId,
    order_side: OrderSide,
) -> TradeId {
    let seed = format!(
        "polymarket-position-op:{account_id}:{transaction_id}:{instrument_id}:{order_side}"
    );
    TradeId::new(deterministic_uuid_v5(&seed))
}

fn position_operation_venue_order_id(
    account_id: AccountId,
    transaction_id: &str,
    instrument_id: InstrumentId,
    order_side: OrderSide,
) -> VenueOrderId {
    let seed = format!(
        "polymarket-position-op-order:{account_id}:{transaction_id}:{instrument_id}:{order_side}"
    );
    VenueOrderId::new(deterministic_uuid_v5(&seed))
}

fn deterministic_uuid_v5(seed: &str) -> String {
    let mut ctx = DigestContext::new(&SHA1_FOR_LEGACY_USE_ONLY);
    ctx.update(&UUID_NAMESPACE_OID);
    ctx.update(seed.as_bytes());
    let hash = ctx.finish();
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&hash.as_ref()[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes).to_string()
}
