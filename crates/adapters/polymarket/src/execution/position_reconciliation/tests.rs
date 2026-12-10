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

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use ahash::{AHashMap, AHashSet};
use alloy_primitives::{Address, U256};
use axum::{Json, Router, extract::Query, http::StatusCode, response::IntoResponse, routing::get};
use nautilus_common::{
    messages::{ExecutionEvent, ExecutionReport},
    signal::Signal,
};
use nautilus_core::{
    Params, UUID4, UnixNanos, collections::AtomicMap, time::get_atomic_clock_realtime,
};
use nautilus_execution::reconciliation::is_inferred_reconciliation_trade_id_format;
use nautilus_live::ExecutionEventEmitter;
use nautilus_model::{
    enums::{AccountType, LiquiditySide, OrderSide},
    identifiers::{AccountId, InstrumentId, Symbol, TradeId, TraderId, VenueOrderId},
    instruments::{Instrument, InstrumentAny, stubs::binary_option},
    types::{Currency, Money, Price, Quantity},
};
use parking_lot::Mutex;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::json;
use ustr::Ustr;

use super::{
    CachedPositionSnapshot, ConvertGroup, ConvertRequest, LegRole, MergeRequest, OperationPhase,
    PositionOperationRequest, PositionReconciliation, ReconciliationInner, SplitRequest,
    TrackedLeg, TrackedOperation, TrackedPositionLeg,
    effects::{
        CONVERT_SIGNAL_NAME, FAILED_SIGNAL_NAME, MERGE_SIGNAL_NAME, OperationEffect,
        SPLIT_SIGNAL_NAME, SignalPayload, position_operation_trade_id,
    },
    neg_risk::discover_convert_minted_legs,
};
use crate::{
    common::{
        consts::{MARKET_VERSION_KEY, MARKET_VERSION_V2},
        credential::{Credential, RelayerApiKey},
        enums::{PolymarketSignatureType, PolymarketTradeStatus},
    },
    execution::{
        collateral::{AppliedBalance, CollateralLocks},
        settlement::{AdmittedLeg, AdmittedTrade, SettlementRegistry},
    },
    http::{
        clob::PolymarketClobHttpClient,
        query::AssetType,
        relayer::{PolymarketRelayerHttpClient, RelayerTransactionState},
    },
    positions::calldata::parse_v2_neg_risk_condition,
    signing::eip712::parse_bytes32,
};

#[tokio::test]
async fn confirmed_split_retries_application_without_relayer_query() {
    let account_id = AccountId::from("POLYMARKET-001");
    let legs = vec![
        TrackedPositionLeg {
            instrument_id: InstrumentId::from("0xabc-1.POLYMARKET"),
            token_id: "1".to_string(),
            asset_type: AssetType::Conditional,
        },
        TrackedPositionLeg {
            instrument_id: InstrumentId::from("0xabc-2.POLYMARKET"),
            token_id: "2".to_string(),
            asset_type: AssetType::Conditional,
        },
    ];
    let mut inner = ReconciliationInner {
        active: true,
        next_id: 1,
        revision: 1,
        ..ReconciliationInner::default()
    };
    inner.operations.insert(
        1,
        TrackedOperation {
            legs: legs
                .iter()
                .map(|leg| TrackedLeg {
                    leg: leg.clone(),
                    role: LegRole::Mint,
                })
                .collect(),
            revision_legs: legs.iter().map(|leg| leg.instrument_id).collect(),
            amount: dec!(2.25),
            effect: OperationEffect {
                pusd_delta: dec!(-2.25),
                signal: SignalPayload::split(
                    account_id,
                    "0xabc".to_string(),
                    legs.clone(),
                    dec!(2.25),
                ),
            },
            transaction_id: Some("tx-1".to_string()),
            phase: OperationPhase::FastPath,
            completed_revision: None,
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
    let state = PositionReconciliation {
        account_id,
        deposit_wallet: Address::ZERO,
        inner: Mutex::new(inner),
        relayer: Mutex::new(None),
        http_client: None,
        signature_type: PolymarketSignatureType::Poly1271,
        token_instruments: Arc::new(AtomicMap::new()),
        load_ids: None,
        cached_positions: Mutex::new(AHashMap::new()),
        collateral_locks: Arc::clone(&collateral),
        settlement: Arc::clone(&settlement),
        emitter,
    };

    state.confirm_operation(1, "tx-1").await;
    {
        let inner = state.inner.lock();
        assert_eq!(inner.operations[&1].phase, OperationPhase::Confirmed);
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
            collateral.apply_refresh(ticket, Money::from("100 pUSD"), UnixNanos::from(1_u64)),
            Ok(AppliedBalance::Fresh(_)),
        ));
    }

    let gate = state.begin_report(UUID4::new()).await;
    {
        let inner = state.inner.lock();
        assert_eq!(inner.operations[&1].phase, OperationPhase::Completed);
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
                assert_eq!(signal.name.as_str(), SPLIT_SIGNAL_NAME);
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

#[tokio::test]
async fn split_with_single_scoped_leg_retires_and_preserves_full_signal_payload() {
    let account_id = AccountId::from("POLYMARKET-001");
    let yes_leg = TrackedPositionLeg {
        instrument_id: InstrumentId::from("0xabc-1.POLYMARKET"),
        token_id: "1".to_string(),
        asset_type: AssetType::Conditional,
    };
    let no_leg = TrackedPositionLeg {
        instrument_id: InstrumentId::from("0xabc-2.POLYMARKET"),
        token_id: "2".to_string(),
        asset_type: AssetType::Conditional,
    };
    let settlement = Arc::new(SettlementRegistry::new(account_id));
    let collateral = Arc::new(Mutex::new(CollateralLocks::default()));
    {
        let mut locks = collateral.lock();
        let ticket = locks.begin_refresh(&settlement);
        locks
            .apply_refresh(ticket, Money::from("50 pUSD"), UnixNanos::from(1_u64))
            .unwrap();
    }
    let mut emitter = ExecutionEventEmitter::new(
        get_atomic_clock_realtime(),
        TraderId::from("TRADER-001"),
        account_id,
        AccountType::Cash,
        Some(Currency::pUSD()),
    );
    let (sender, mut events) = tokio::sync::mpsc::unbounded_channel();
    emitter.set_sender(sender);
    let state = Arc::new(PositionReconciliation {
        account_id,
        deposit_wallet: Address::ZERO,
        inner: Mutex::new(ReconciliationInner {
            active: true,
            ..ReconciliationInner::default()
        }),
        relayer: Mutex::new(None),
        http_client: None,
        signature_type: PolymarketSignatureType::Poly1271,
        token_instruments: Arc::new(AtomicMap::new()),
        load_ids: Some(vec![yes_leg.instrument_id]),
        cached_positions: Mutex::new(AHashMap::new()),
        collateral_locks: Arc::clone(&collateral),
        settlement: Arc::clone(&settlement),
        emitter,
    });

    let mut guard = state
        .begin_operation(PositionOperationRequest::Split(SplitRequest {
            condition_id: "0xabc".to_string(),
            legs: vec![yes_leg.clone(), no_leg.clone()],
            amount: dec!(5),
        }))
        .unwrap();

    {
        let inner = state.inner.lock();
        let op = &inner.operations[&1];
        assert_eq!(op.legs.len(), 1);
        assert_eq!(op.legs[0].leg.instrument_id, yes_leg.instrument_id);
        assert_eq!(
            op.revision_legs,
            vec![yes_leg.instrument_id, no_leg.instrument_id]
        );
    }

    guard
        .finish("tx-scoped-split", &RelayerTransactionState::Confirmed, None)
        .await;

    let mut signal_payload = None;

    while let Ok(event) = events.try_recv() {
        if let ExecutionEvent::Data(data) = event {
            let signal = data
                .data
                .as_ref()
                .as_any()
                .downcast_ref::<Signal>()
                .expect("expected split signal");
            assert_eq!(signal.name.as_str(), SPLIT_SIGNAL_NAME);
            signal_payload =
                Some(serde_json::from_str::<serde_json::Value>(&signal.value).unwrap());
        }
    }
    let payload = signal_payload.expect("expected split signal payload");
    assert_eq!(payload["legs"].as_array().unwrap().len(), 2);
    assert_eq!(payload["pusd_delta"], "-5");

    // Retiring only the in-scope leg removes the completed operation completely.
    let gate = state.begin_report(UUID4::new()).await;
    let covered = AHashSet::from([yes_leg.instrument_id]);
    state.record_report(gate.command_id, gate.revision, &covered, AHashSet::new());
    assert!(state.inner.lock().operations.is_empty());
}

#[rstest::rstest]
fn test_discover_convert_minted_legs_v1_and_v2() {
    let token_instruments = Arc::new(AtomicMap::new());

    let make_bo = |cid: &str, token: &str, outcome: &str, info: Params| {
        let mut bo = binary_option();
        bo.id = InstrumentId::from(format!("{cid}-{token}.POLYMARKET").as_str());
        bo.raw_symbol = Symbol::from(token);
        bo.outcome = Some(Ustr::from(outcome));
        bo.info = Some(info);
        InstrumentAny::BinaryOption(bo)
    };

    // V1 NegRisk group: market_id = 0xaa...aa00
    let nrm_hex = format!("0x{}00", "aa".repeat(31));
    let nrm_bytes = parse_bytes32(&nrm_hex, "neg_risk_market_id").unwrap();
    let cid0 = format!("0x{}00", "11".repeat(31));
    let cid1 = format!("0x{}01", "11".repeat(31));
    let cid2 = format!("0x{}02", "11".repeat(31));
    let other_cid = format!("0x{}03", "99".repeat(31));

    // Condition 0 (burned): Yes + No
    token_instruments.insert(
        Ustr::from("100"),
        make_bo(
            &cid0,
            "100",
            "Yes",
            Params::new(
                [
                    (MARKET_VERSION_KEY.to_string(), json!("v1")),
                    ("condition_id".to_string(), json!(cid0)),
                    (
                        "question_id".to_string(),
                        json!(format!("0x{}00", "aa".repeat(31))),
                    ),
                ]
                .into(),
            ),
        ),
    );
    // Condition 1 (sibling, matched via question_id)
    token_instruments.insert(
        Ustr::from("200"),
        make_bo(
            &cid1,
            "200",
            "Yes",
            Params::new(
                [
                    (MARKET_VERSION_KEY.to_string(), json!("v1")),
                    ("condition_id".to_string(), json!(cid1)),
                    (
                        "question_id".to_string(),
                        json!(format!("0x{}01", "aa".repeat(31))),
                    ),
                ]
                .into(),
            ),
        ),
    );
    token_instruments.insert(
        Ustr::from("201"),
        make_bo(
            &cid1,
            "201",
            "No",
            Params::new(
                [
                    (MARKET_VERSION_KEY.to_string(), json!("v1")),
                    ("condition_id".to_string(), json!(cid1)),
                    (
                        "question_id".to_string(),
                        json!(format!("0x{}01", "aa".repeat(31))),
                    ),
                ]
                .into(),
            ),
        ),
    );
    // Condition 2 (sibling, matched via gamma_market negRiskMarketID fallback)
    token_instruments.insert(
        Ustr::from("300"),
        make_bo(
            &cid2,
            "300",
            "Yes",
            Params::new(
                [
                    (MARKET_VERSION_KEY.to_string(), json!("v1")),
                    ("condition_id".to_string(), json!(cid2)),
                    (
                        "gamma_market".to_string(),
                        json!(format!(r#"{{"negRiskMarketID":"{nrm_hex}"}}"#)),
                    ),
                ]
                .into(),
            ),
        ),
    );
    // Unrelated V1 market
    token_instruments.insert(
        Ustr::from("900"),
        make_bo(
            &other_cid,
            "900",
            "Yes",
            Params::new(
                [
                    (MARKET_VERSION_KEY.to_string(), json!("v1")),
                    ("condition_id".to_string(), json!(other_cid)),
                    (
                        "question_id".to_string(),
                        json!(format!("0x{}00", "bb".repeat(31))),
                    ),
                ]
                .into(),
            ),
        ),
    );

    // V2 NegRisk group
    let make_v2_cid = |idx: u16| {
        let mut bytes = [0x55_u8; 31];
        bytes[0] = 2;
        bytes[17..19].copy_from_slice(&3_u16.to_be_bytes());
        bytes[29..31].copy_from_slice(&idx.to_be_bytes());
        format!("0x{}00", alloy_primitives::hex::encode(bytes))
    };
    let v2_cid0 = make_v2_cid(0);
    let v2_cid1 = make_v2_cid(1);
    let v2_cid2 = make_v2_cid(2);
    let v2_parsed0 = parse_v2_neg_risk_condition(&v2_cid0).unwrap();
    let v2_yes1: U256 = U256::from_be_slice(
        parse_v2_neg_risk_condition(&v2_cid1)
            .unwrap()
            .condition_id
            .as_slice(),
    ) << 8;
    let v2_no1 = v2_yes1 + U256::from(1_u8);
    let v2_yes2: U256 = U256::from_be_slice(
        parse_v2_neg_risk_condition(&v2_cid2)
            .unwrap()
            .condition_id
            .as_slice(),
    ) << 8;

    for (cid, pos_id, outcome) in [
        (&v2_cid1, v2_yes1, "Yes"),
        (&v2_cid1, v2_no1, "No"),
        (&v2_cid2, v2_yes2, "Yes"),
    ] {
        let token = pos_id.to_string();
        token_instruments.insert(
            Ustr::from(&token),
            make_bo(
                cid,
                &token,
                outcome,
                Params::new(
                    [
                        (MARKET_VERSION_KEY.to_string(), json!(MARKET_VERSION_V2)),
                        ("condition_id".to_string(), json!(cid)),
                    ]
                    .into(),
                ),
            ),
        );
    }

    let mut burned_v1 = AHashSet::new();
    burned_v1.insert(parse_bytes32(&cid0, "condition_id").unwrap());
    let minted_v1 = discover_convert_minted_legs(
        &token_instruments,
        None,
        &ConvertGroup::V1 {
            neg_risk_market_id: nrm_bytes,
            burned_conditions: burned_v1,
        },
    );
    let expected_v1 = vec![
        InstrumentId::from(format!("{cid1}-200.POLYMARKET").as_str()),
        InstrumentId::from(format!("{cid2}-300.POLYMARKET").as_str()),
    ];
    assert_eq!(
        minted_v1
            .iter()
            .map(|leg| leg.instrument_id)
            .collect::<Vec<_>>(),
        expected_v1
    );

    let mut burned_v2 = AHashSet::new();
    burned_v2.insert(v2_parsed0.condition_id);
    let minted_v2 = discover_convert_minted_legs(
        &token_instruments,
        None,
        &ConvertGroup::V2 {
            event_id: v2_parsed0.event_id,
            burned_conditions: burned_v2,
        },
    );
    let mut expected_v2 = vec![
        InstrumentId::from(format!("{v2_cid1}-{v2_yes1}.POLYMARKET").as_str()),
        InstrumentId::from(format!("{v2_cid2}-{v2_yes2}.POLYMARKET").as_str()),
    ];
    expected_v2.sort_by_key(ToString::to_string);
    assert_eq!(
        minted_v2
            .iter()
            .map(|leg| leg.instrument_id)
            .collect::<Vec<_>>(),
        expected_v2
    );
}

#[rstest::rstest]
fn test_position_reconciliation_is_current_pauses_unapplied_operation_legs() {
    let account_id = AccountId::from("POLYMARKET-001");
    let yes_id = InstrumentId::from("0xabc-1.POLYMARKET");
    let no_id = InstrumentId::from("0xabc-2.POLYMARKET");
    let other_id = InstrumentId::from("0xdef-9.POLYMARKET");
    let legs = vec![
        TrackedPositionLeg {
            instrument_id: yes_id,
            token_id: "1".to_string(),
            asset_type: AssetType::Conditional,
        },
        TrackedPositionLeg {
            instrument_id: no_id,
            token_id: "2".to_string(),
            asset_type: AssetType::Conditional,
        },
    ];
    let settlement = Arc::new(SettlementRegistry::new(account_id));
    let collateral = Arc::new(Mutex::new(CollateralLocks::default()));
    let emitter = ExecutionEventEmitter::new(
        get_atomic_clock_realtime(),
        TraderId::from("TRADER-001"),
        account_id,
        AccountType::Cash,
        Some(Currency::pUSD()),
    );
    let state = Arc::new(PositionReconciliation {
        account_id,
        deposit_wallet: Address::ZERO,
        inner: Mutex::new(ReconciliationInner {
            active: true,
            ..ReconciliationInner::default()
        }),
        relayer: Mutex::new(None),
        http_client: None,
        signature_type: PolymarketSignatureType::Poly1271,
        token_instruments: Arc::new(AtomicMap::new()),
        load_ids: None,
        cached_positions: Mutex::new(AHashMap::new()),
        collateral_locks: collateral,
        settlement,
        emitter,
    });

    let mut guard = state
        .begin_operation(PositionOperationRequest::Split(SplitRequest {
            condition_id: "0xabc".to_string(),
            legs: legs.clone(),
            amount: dec!(5),
        }))
        .unwrap();
    guard.armed = false;

    let cmd_during_unapplied = UUID4::new();
    let rev_during_unapplied = state.inner.lock().revision;
    state.record_report(
        cmd_during_unapplied,
        rev_during_unapplied,
        &AHashSet::new(),
        AHashSet::new(),
    );

    for phase in [
        OperationPhase::FastPath,
        OperationPhase::Periodic,
        OperationPhase::Confirmed,
        OperationPhase::Applying,
    ] {
        state.inner.lock().operations.get_mut(&1).unwrap().phase = phase;
        assert!(
            !state.position_reconciliation_is_current(cmd_during_unapplied, (yes_id, account_id)),
            "expected synthetic reconciliation paused on yes_id during {phase:?}",
        );
        assert!(
            !state.position_reconciliation_is_current(cmd_during_unapplied, (no_id, account_id)),
            "expected synthetic reconciliation paused on no_id during {phase:?}",
        );
        assert!(
            state.position_reconciliation_is_current(cmd_during_unapplied, (other_id, account_id)),
            "unrelated leg must remain current during {phase:?}",
        );
    }

    // Complete the operation and bump leg revisions.
    let completed_rev = {
        let mut inner = state.inner.lock();
        super::bump_leg_revisions(&mut inner, [yes_id, no_id]);
        let completed_rev = inner.revision;
        let op = inner.operations.get_mut(&1).unwrap();
        op.phase = OperationPhase::Completed;
        op.completed_revision = Some(completed_rev);
        completed_rev
    };
    assert!(!state.position_reconciliation_is_current(cmd_during_unapplied, (yes_id, account_id)));

    let cmd_after_complete = UUID4::new();
    state.record_report(
        cmd_after_complete,
        completed_rev,
        &AHashSet::new(),
        AHashSet::new(),
    );
    assert!(state.position_reconciliation_is_current(cmd_after_complete, (yes_id, account_id)));
    assert!(state.position_reconciliation_is_current(cmd_after_complete, (no_id, account_id)));

    // Abandoning an unapplied operation unpauses fresh commands and invalidates in-flight ones.
    let mut guard2 = state
        .begin_operation(PositionOperationRequest::Split(SplitRequest {
            condition_id: "0xabc".to_string(),
            legs: legs.clone(),
            amount: dec!(5),
        }))
        .unwrap();
    let op2_id = guard2.operation_id;
    guard2.armed = false;
    let cmd_before_abandon = UUID4::new();
    let rev_before_abandon = state.inner.lock().revision;
    state.record_report(
        cmd_before_abandon,
        rev_before_abandon,
        &AHashSet::new(),
        AHashSet::new(),
    );
    assert!(!state.position_reconciliation_is_current(cmd_before_abandon, (yes_id, account_id)));

    state.abandon_operation(op2_id);
    assert!(!state.position_reconciliation_is_current(cmd_before_abandon, (yes_id, account_id)));

    let cmd_after_abandon = UUID4::new();
    let rev_after_abandon = state.inner.lock().revision;
    state.record_report(
        cmd_after_abandon,
        rev_after_abandon,
        &AHashSet::new(),
        AHashSet::new(),
    );
    assert!(state.position_reconciliation_is_current(cmd_after_abandon, (yes_id, account_id)));

    // Failing a periodic transaction also unpauses fresh commands immediately.
    let mut guard3 = state
        .begin_operation(PositionOperationRequest::Split(SplitRequest {
            condition_id: "0xabc".to_string(),
            legs,
            amount: dec!(5),
        }))
        .unwrap();
    let op3_id = guard3.operation_id;
    guard3.armed = false;
    {
        let mut inner = state.inner.lock();
        let op = inner.operations.get_mut(&op3_id).unwrap();
        op.phase = OperationPhase::Periodic;
        op.transaction_id = Some("tx-fail".to_string());
    }
    let cmd_before_fail = UUID4::new();
    let rev_before_fail = state.inner.lock().revision;
    state.record_report(
        cmd_before_fail,
        rev_before_fail,
        &AHashSet::new(),
        AHashSet::new(),
    );
    assert!(!state.position_reconciliation_is_current(cmd_before_fail, (yes_id, account_id)));

    state.fail_transaction_with_signal("tx-fail", "STATE_FAILED", None);
    let cmd_after_fail = UUID4::new();
    let rev_after_fail = state.inner.lock().revision;
    state.record_report(
        cmd_after_fail,
        rev_after_fail,
        &AHashSet::new(),
        AHashSet::new(),
    );
    assert!(state.position_reconciliation_is_current(cmd_after_fail, (yes_id, account_id)));
}

#[tokio::test]
async fn test_record_report_retires_only_post_completion_covered_legs() {
    let account_id = AccountId::from("POLYMARKET-001");
    let nrm_hex = format!("0x{}00", "aa".repeat(31));
    let nrm_bytes = parse_bytes32(&nrm_hex, "neg_risk_market_id").unwrap();
    let cid0 = format!("0x{}00", "11".repeat(31));
    let cid1 = format!("0x{}01", "11".repeat(31));

    let make_bo = |cid: &str, token: &str, outcome: &str, idx: u8| {
        let mut bo = binary_option();
        bo.id = InstrumentId::from(format!("{cid}-{token}.POLYMARKET").as_str());
        bo.raw_symbol = Symbol::from(token);
        bo.outcome = Some(Ustr::from(outcome));
        bo.info = Some(Params::new(
            [
                (MARKET_VERSION_KEY.to_string(), json!("v1")),
                ("condition_id".to_string(), json!(cid)),
                (
                    "question_id".to_string(),
                    json!(format!("0x{}{idx:02x}", "aa".repeat(31))),
                ),
            ]
            .into(),
        ));
        InstrumentAny::BinaryOption(bo)
    };

    let token_instruments = Arc::new(AtomicMap::new());
    let no0 = make_bo(&cid0, "101", "No", 0);
    let yes1 = make_bo(&cid1, "200", "Yes", 1);
    let no0_id = no0.id();
    let yes1_id = yes1.id();
    token_instruments.insert(Ustr::from("101"), no0);
    token_instruments.insert(Ustr::from("200"), yes1);

    let settlement = Arc::new(SettlementRegistry::new(account_id));
    let collateral = Arc::new(Mutex::new(CollateralLocks::default()));
    let mut emitter = ExecutionEventEmitter::new(
        get_atomic_clock_realtime(),
        TraderId::from("TRADER-001"),
        account_id,
        AccountType::Cash,
        Some(Currency::pUSD()),
    );
    let (sender, _events) = tokio::sync::mpsc::unbounded_channel();
    emitter.set_sender(sender);

    let state = Arc::new(PositionReconciliation {
        account_id,
        deposit_wallet: Address::ZERO,
        inner: Mutex::new(ReconciliationInner {
            active: true,
            ..ReconciliationInner::default()
        }),
        relayer: Mutex::new(None),
        http_client: None,
        signature_type: PolymarketSignatureType::Poly1271,
        token_instruments,
        load_ids: None,
        cached_positions: Mutex::new(AHashMap::from([(
            no0_id,
            CachedPositionSnapshot {
                quantity: dec!(10),
                avg_px_open: Some(dec!(0.60)),
            },
        )])),
        collateral_locks: collateral,
        settlement,
        emitter,
    });

    let burned_conditions = AHashSet::from([parse_bytes32(&cid0, "condition_id").unwrap()]);
    let mut guard = state
        .begin_operation(PositionOperationRequest::Convert(ConvertRequest {
            group: ConvertGroup::V1 {
                neg_risk_market_id: nrm_bytes,
                burned_conditions,
            },
            market_version: "v1",
            burned_condition_ids: vec![cid0.clone()],
            burned_legs: vec![TrackedPositionLeg {
                instrument_id: no0_id,
                token_id: "101".to_string(),
                asset_type: AssetType::Conditional,
            }],
            amount: dec!(10),
            pusd_credit: Decimal::ZERO,
        }))
        .unwrap();

    // Unapplied phases (FastPath, Periodic) must not populate gate.legs before completion
    let stale_gate = state.begin_report(UUID4::new()).await;
    assert!(stale_gate.legs.is_empty());

    state.inner.lock().operations.get_mut(&1).unwrap().phase = OperationPhase::Periodic;
    let periodic_gate = state.begin_report(UUID4::new()).await;
    assert!(periodic_gate.legs.is_empty());

    state.inner.lock().operations.get_mut(&1).unwrap().phase = OperationPhase::FastPath;
    guard
        .finish("tx-retire", &RelayerTransactionState::Confirmed, None)
        .await;

    let all_legs = AHashSet::from([no0_id, yes1_id]);
    state.record_report(
        stale_gate.command_id,
        stale_gate.revision,
        &all_legs,
        AHashSet::new(),
    );
    assert_eq!(state.inner.lock().operations[&1].legs.len(), 2);

    // Post-completion report populates gate.legs; blocked burned leg only retires the minted leg
    let post_gate = state.begin_report(UUID4::new()).await;
    let post_gate_ids = post_gate
        .legs
        .iter()
        .map(|leg| leg.instrument_id)
        .collect::<AHashSet<_>>();
    assert_eq!(post_gate_ids, all_legs);
    state.record_report(
        post_gate.command_id,
        post_gate.revision,
        &AHashSet::from([yes1_id]),
        AHashSet::from([no0_id]),
    );
    {
        let inner = state.inner.lock();
        assert_eq!(inner.operations[&1].legs.len(), 1);
        assert_eq!(inner.operations[&1].legs[0].leg.instrument_id, no0_id);
    }

    // Subsequent post-completion report covering flattened burned leg removes the operation
    let final_gate = state.begin_report(UUID4::new()).await;
    assert_eq!(final_gate.legs.len(), 1);
    assert_eq!(final_gate.legs[0].instrument_id, no0_id);
    state.record_report(
        final_gate.command_id,
        final_gate.revision,
        &AHashSet::from([no0_id]),
        AHashSet::new(),
    );
    assert!(state.inner.lock().operations.is_empty());
    assert!(state.begin_report(UUID4::new()).await.legs.is_empty());
}

#[tokio::test]
async fn test_convert_burn_leg_clamps_to_cached_quantity() {
    let account_id = AccountId::from("POLYMARKET-001");
    let nrm_hex = format!("0x{}00", "aa".repeat(31));
    let nrm_bytes = parse_bytes32(&nrm_hex, "neg_risk_market_id").unwrap();
    let cid0 = format!("0x{}00", "11".repeat(31));
    let cid1 = format!("0x{}01", "11".repeat(31));
    let cid2 = format!("0x{}02", "11".repeat(31));

    let make_bo = |cid: &str, token: &str, outcome: &str, idx: u8| {
        let mut bo = binary_option();
        bo.id = InstrumentId::from(format!("{cid}-{token}.POLYMARKET").as_str());
        bo.raw_symbol = Symbol::from(token);
        bo.outcome = Some(Ustr::from(outcome));
        bo.info = Some(Params::new(
            [
                (MARKET_VERSION_KEY.to_string(), json!("v1")),
                ("condition_id".to_string(), json!(cid)),
                (
                    "question_id".to_string(),
                    json!(format!("0x{}{idx:02x}", "aa".repeat(31))),
                ),
            ]
            .into(),
        ));
        InstrumentAny::BinaryOption(bo)
    };

    let token_instruments = Arc::new(AtomicMap::new());
    let no0 = make_bo(&cid0, "101", "No", 0);
    let no1 = make_bo(&cid1, "201", "No", 1);
    let yes2 = make_bo(&cid2, "300", "Yes", 2);
    let no0_id = no0.id();
    let no1_id = no1.id();
    let yes2_id = yes2.id();
    token_instruments.insert(Ustr::from("101"), no0);
    token_instruments.insert(Ustr::from("201"), no1);
    token_instruments.insert(Ustr::from("300"), yes2);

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

    // no0 is absent from cache (0 cached qty); no1 has only 4 shares cached (< convert amount 10)
    let state = Arc::new(PositionReconciliation {
        account_id,
        deposit_wallet: Address::ZERO,
        inner: Mutex::new(ReconciliationInner {
            active: true,
            ..ReconciliationInner::default()
        }),
        relayer: Mutex::new(None),
        http_client: None,
        signature_type: PolymarketSignatureType::Poly1271,
        token_instruments,
        load_ids: None,
        cached_positions: Mutex::new(AHashMap::from([(
            no1_id,
            CachedPositionSnapshot {
                quantity: dec!(4),
                avg_px_open: Some(dec!(0.65)),
            },
        )])),
        collateral_locks: collateral,
        settlement,
        emitter,
    });

    let burned_conditions = AHashSet::from([
        parse_bytes32(&cid0, "condition_id").unwrap(),
        parse_bytes32(&cid1, "condition_id").unwrap(),
    ]);
    let mut guard = state
        .begin_operation(PositionOperationRequest::Convert(ConvertRequest {
            group: ConvertGroup::V1 {
                neg_risk_market_id: nrm_bytes,
                burned_conditions,
            },
            market_version: "v1",
            burned_condition_ids: vec![cid0.clone(), cid1.clone()],
            burned_legs: vec![
                TrackedPositionLeg {
                    instrument_id: no0_id,
                    token_id: "101".to_string(),
                    asset_type: AssetType::Conditional,
                },
                TrackedPositionLeg {
                    instrument_id: no1_id,
                    token_id: "201".to_string(),
                    asset_type: AssetType::Conditional,
                },
            ],
            amount: dec!(10),
            pusd_credit: dec!(10),
        }))
        .unwrap();

    guard
        .finish("tx-burn-clamp", &RelayerTransactionState::Confirmed, None)
        .await;

    let mut fills = Vec::new();
    let mut signal_seen = false;

    while let Ok(event) = events.try_recv() {
        match event {
            ExecutionEvent::Report(ExecutionReport::Fill(report)) => {
                assert!(!signal_seen);
                fills.push(*report);
            }
            ExecutionEvent::Data(_) => signal_seen = true,
            _ => panic!("unexpected event"),
        }
    }

    assert!(signal_seen);
    assert_eq!(fills.len(), 2);
    assert!(fills.iter().all(|f| f.instrument_id != no0_id));

    assert_eq!(fills[0].instrument_id, no1_id);
    assert_eq!(fills[0].order_side, OrderSide::Sell);
    assert_eq!(fills[0].last_qty.as_decimal(), dec!(4));
    assert_eq!(fills[0].last_px.as_decimal(), dec!(0.65));

    assert_eq!(fills[1].instrument_id, yes2_id);
    assert_eq!(fills[1].order_side, OrderSide::Buy);
    assert_eq!(fills[1].last_qty.as_decimal(), dec!(10));

    let cached = state.cached_positions.lock();
    assert!(!cached.contains_key(&no0_id));
    assert!(!cached.contains_key(&no1_id));
    assert_eq!(cached[&yes2_id].quantity, dec!(10));
}

#[tokio::test]
async fn test_convert_pre_signal_refresh_failure_defers_and_retries_on_begin_report() {
    let fail_updates = Arc::new(AtomicBool::new(true));
    let router = Router::new()
        .route(
            "/balance-allowance/update",
            get({
                let fail = Arc::clone(&fail_updates);
                move || {
                    let fail = Arc::clone(&fail);
                    async move {
                        if fail.load(Ordering::Acquire) {
                            (
                                StatusCode::SERVICE_UNAVAILABLE,
                                Json(serde_json::json!({"error": "busy"})),
                            )
                                .into_response()
                        } else {
                            (StatusCode::OK, Json(serde_json::json!({}))).into_response()
                        }
                    }
                }
            }),
        )
        .route(
            "/balance-allowance",
            get(|| async { Json(serde_json::json!({"balance": "50000000"})) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::runtime::Handle::current()
        .spawn(async move { axum::serve(listener, router).await.unwrap() });

    let account_id = AccountId::from("POLYMARKET-001");
    let credential =
        Credential::new("test-key".into(), "dGVzdA==".into(), "test-pass".into()).unwrap();
    let http_client = PolymarketClobHttpClient::new(
        credential,
        "0x1111111111111111111111111111111111111111".to_string(),
        Some(format!("http://{addr}")),
        5,
    )
    .unwrap();

    let settlement = Arc::new(SettlementRegistry::new(account_id));
    let collateral = Arc::new(Mutex::new(CollateralLocks::default()));
    {
        let mut locks = collateral.lock();
        let ticket = locks.begin_refresh(&settlement);
        locks
            .apply_refresh(ticket, Money::from("40 pUSD"), UnixNanos::from(1_u64))
            .unwrap();
    }
    let mut emitter = ExecutionEventEmitter::new(
        get_atomic_clock_realtime(),
        TraderId::from("TRADER-001"),
        account_id,
        AccountType::Cash,
        Some(Currency::pUSD()),
    );
    let (sender, mut events) = tokio::sync::mpsc::unbounded_channel();
    emitter.set_sender(sender);

    let state = Arc::new(PositionReconciliation {
        account_id,
        deposit_wallet: Address::ZERO,
        inner: Mutex::new(ReconciliationInner {
            active: true,
            ..ReconciliationInner::default()
        }),
        relayer: Mutex::new(None),
        http_client: Some(http_client),
        signature_type: PolymarketSignatureType::Poly1271,
        token_instruments: Arc::new(AtomicMap::new()),
        load_ids: None,
        cached_positions: Mutex::new(AHashMap::new()),
        collateral_locks: Arc::clone(&collateral),
        settlement: Arc::clone(&settlement),
        emitter,
    });

    let burned_leg = TrackedPositionLeg {
        instrument_id: InstrumentId::from("0x11-no.POLYMARKET"),
        token_id: "11".to_string(),
        asset_type: AssetType::Conditional,
    };
    let nrm = parse_bytes32(&format!("0x{}00", "aa".repeat(31)), "neg_risk_market_id").unwrap();
    let mut guard = state
        .begin_operation(PositionOperationRequest::Convert(ConvertRequest {
            group: ConvertGroup::V1 {
                neg_risk_market_id: nrm,
                burned_conditions: AHashSet::new(),
            },
            market_version: "v1",
            burned_condition_ids: Vec::new(),
            burned_legs: vec![burned_leg.clone()],
            amount: dec!(10),
            pusd_credit: dec!(10),
        }))
        .unwrap();

    // Confirm while CLOB /balance-allowance/update fails -> stays Confirmed, no overlay or signal
    guard
        .finish("tx-convert-1", &RelayerTransactionState::Confirmed, None)
        .await;
    assert_eq!(
        state.inner.lock().operations[&1].phase,
        OperationPhase::Confirmed
    );
    assert!(state.inner.lock().completed_transactions.is_empty());
    assert!(!collateral.lock().has_local_position_overlay());
    assert!(events.try_recv().is_err());

    // While Confirmed retry continues to fail, begin_report must omit unapplied legs from gate.legs
    let failed_gate = state.begin_report(UUID4::new()).await;
    assert!(failed_gate.legs.is_empty());
    assert_eq!(
        state.inner.lock().operations[&1].phase,
        OperationPhase::Confirmed
    );
    assert!(!collateral.lock().has_local_position_overlay());
    assert!(events.try_recv().is_err());

    // Restore CLOB updates -> periodic begin_report retries, fetches collateral, emits signal once
    fail_updates.store(false, Ordering::Release);
    let completed_gate = state.begin_report(UUID4::new()).await;

    assert_eq!(
        state.inner.lock().operations[&1].phase,
        OperationPhase::Completed
    );
    assert_eq!(completed_gate.legs.len(), 1);
    assert_eq!(
        completed_gate.legs[0].instrument_id,
        burned_leg.instrument_id
    );
    assert!(
        state
            .inner
            .lock()
            .completed_transactions
            .contains("tx-convert-1")
    );
    assert!(!collateral.lock().has_local_position_overlay());

    let mut account_total = None;
    let mut convert_signals = Vec::new();

    while let Ok(event) = events.try_recv() {
        match event {
            ExecutionEvent::Account(acc) => {
                assert!(
                    convert_signals.is_empty(),
                    "AccountState must precede completion signal"
                );
                account_total = Some(acc.balances[0].total.as_decimal());
            }
            ExecutionEvent::Data(data) => {
                let signal = data
                    .data
                    .as_ref()
                    .as_any()
                    .downcast_ref::<Signal>()
                    .expect("expected convert signal");
                assert_eq!(signal.name.as_str(), CONVERT_SIGNAL_NAME);
                convert_signals
                    .push(serde_json::from_str::<serde_json::Value>(&signal.value).unwrap());
            }
            _ => panic!("unexpected event"),
        }
    }
    assert_eq!(account_total, Some(dec!(50)));
    assert_eq!(convert_signals.len(), 1);
    assert_eq!(convert_signals[0]["transaction_id"], "tx-convert-1");
    assert_eq!(convert_signals[0]["pusd_delta"], "10");

    server.abort();
}

#[rstest::rstest]
fn test_position_operation_trade_id_matches_inferred_reconciliation_format() {
    let account_id = AccountId::from("POLYMARKET-001");
    let instrument_id = InstrumentId::from("0xabc-1.POLYMARKET");

    let buy_id = position_operation_trade_id(account_id, "tx-1", instrument_id, OrderSide::Buy);
    let sell_id = position_operation_trade_id(account_id, "tx-1", instrument_id, OrderSide::Sell);
    let buy_id_again =
        position_operation_trade_id(account_id, "tx-1", instrument_id, OrderSide::Buy);

    assert_eq!(buy_id, buy_id_again);
    assert_ne!(buy_id, sell_id);
    assert!(
        is_inferred_reconciliation_trade_id_format(&buy_id),
        "projected buy trade_id {buy_id} must match inferred reconciliation UUID-v5 format"
    );
    assert!(
        is_inferred_reconciliation_trade_id_format(&sell_id),
        "projected sell trade_id {sell_id} must match inferred reconciliation UUID-v5 format"
    );
}

#[tokio::test]
async fn test_convert_projects_cost_conserving_fill_reports_before_signal() {
    let account_id = AccountId::from("POLYMARKET-001");
    let nrm_hex = format!("0x{}00", "aa".repeat(31));
    let nrm_bytes = parse_bytes32(&nrm_hex, "neg_risk_market_id").unwrap();
    let cid0 = format!("0x{}00", "11".repeat(31));
    let cid1 = format!("0x{}01", "11".repeat(31));
    let cid2 = format!("0x{}02", "11".repeat(31));

    let make_bo = |cid: &str, token: &str, outcome: &str, idx: u8| {
        let mut bo = binary_option();
        bo.id = InstrumentId::from(format!("{cid}-{token}.POLYMARKET").as_str());
        bo.raw_symbol = Symbol::from(token);
        bo.outcome = Some(Ustr::from(outcome));
        bo.info = Some(Params::new(
            [
                (MARKET_VERSION_KEY.to_string(), json!("v1")),
                ("condition_id".to_string(), json!(cid)),
                (
                    "question_id".to_string(),
                    json!(format!("0x{}{idx:02x}", "aa".repeat(31))),
                ),
            ]
            .into(),
        ));
        InstrumentAny::BinaryOption(bo)
    };

    let token_instruments = Arc::new(AtomicMap::new());
    let no0 = make_bo(&cid0, "101", "No", 0);
    let no1 = make_bo(&cid1, "201", "No", 1);
    let yes2 = make_bo(&cid2, "300", "Yes", 2);
    let no0_id = no0.id();
    let no1_id = no1.id();
    let yes2_id = yes2.id();
    token_instruments.insert(Ustr::from("101"), no0);
    token_instruments.insert(Ustr::from("201"), no1);
    token_instruments.insert(Ustr::from("300"), yes2);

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

    let state = Arc::new(PositionReconciliation {
        account_id,
        deposit_wallet: Address::ZERO,
        inner: Mutex::new(ReconciliationInner {
            active: true,
            ..ReconciliationInner::default()
        }),
        relayer: Mutex::new(None),
        http_client: None,
        signature_type: PolymarketSignatureType::Poly1271,
        token_instruments,
        load_ids: None,
        cached_positions: Mutex::new(AHashMap::from([
            (
                no0_id,
                CachedPositionSnapshot {
                    quantity: dec!(10),
                    avg_px_open: Some(dec!(0.60)),
                },
            ),
            (
                no1_id,
                CachedPositionSnapshot {
                    quantity: dec!(10),
                    avg_px_open: Some(dec!(0.70)),
                },
            ),
        ])),
        collateral_locks: collateral,
        settlement,
        emitter,
    });

    let burned_conditions = AHashSet::from([
        parse_bytes32(&cid0, "condition_id").unwrap(),
        parse_bytes32(&cid1, "condition_id").unwrap(),
    ]);
    let mut guard = state
        .begin_operation(PositionOperationRequest::Convert(ConvertRequest {
            group: ConvertGroup::V1 {
                neg_risk_market_id: nrm_bytes,
                burned_conditions,
            },
            market_version: "v1",
            burned_condition_ids: vec![cid0.clone(), cid1.clone()],
            burned_legs: vec![
                TrackedPositionLeg {
                    instrument_id: no0_id,
                    token_id: "101".to_string(),
                    asset_type: AssetType::Conditional,
                },
                TrackedPositionLeg {
                    instrument_id: no1_id,
                    token_id: "201".to_string(),
                    asset_type: AssetType::Conditional,
                },
            ],
            amount: dec!(10),
            pusd_credit: dec!(10),
        }))
        .unwrap();

    guard
        .finish("tx-convert-proj", &RelayerTransactionState::Confirmed, None)
        .await;

    let mut fills = Vec::new();
    let mut signal_seen = false;

    while let Ok(event) = events.try_recv() {
        match event {
            ExecutionEvent::Report(ExecutionReport::Fill(report)) => {
                assert!(
                    !signal_seen,
                    "all projected FillReports must precede completion signal"
                );
                assert!(is_inferred_reconciliation_trade_id_format(&report.trade_id));
                fills.push(*report);
            }
            ExecutionEvent::Data(data) => {
                let signal = data
                    .data
                    .as_ref()
                    .as_any()
                    .downcast_ref::<Signal>()
                    .expect("expected convert signal");
                assert_eq!(signal.name.as_str(), CONVERT_SIGNAL_NAME);
                signal_seen = true;
            }
            _ => panic!("unexpected event"),
        }
    }

    assert!(signal_seen);
    assert_eq!(fills.len(), 3);
    assert_eq!(fills[0].instrument_id, no0_id);
    assert_eq!(fills[0].order_side, OrderSide::Sell);
    assert_eq!(fills[0].last_qty.as_decimal(), dec!(10));
    assert_eq!(fills[0].last_px.as_decimal(), dec!(0.60));

    assert_eq!(fills[1].instrument_id, no1_id);
    assert_eq!(fills[1].order_side, OrderSide::Sell);
    assert_eq!(fills[1].last_qty.as_decimal(), dec!(10));
    assert_eq!(fills[1].last_px.as_decimal(), dec!(0.70));

    // Residual cost basis: (0.60 + 0.70 - 1.00) / 1 = 0.30
    assert_eq!(fills[2].instrument_id, yes2_id);
    assert_eq!(fills[2].order_side, OrderSide::Buy);
    assert_eq!(fills[2].last_qty.as_decimal(), dec!(10));
    assert_eq!(fills[2].last_px.as_decimal(), dec!(0.30));
}

fn admit_buy_trade(
    registry: &SettlementRegistry,
    trade_id: &str,
    spend: &str,
    status: PolymarketTradeStatus,
) {
    registry.admit_rest_result(&AdmittedTrade {
        venue_trade_id: format!("venue-{trade_id}"),
        status,
        legs: vec![AdmittedLeg {
            venue_order_id: VenueOrderId::from(format!("order-{trade_id}").as_str()),
            trade_id: TradeId::from(trade_id),
            instrument_id: InstrumentId::from("TOKEN-A.POLYMARKET"),
            order_side: OrderSide::Buy,
            liquidity_side: LiquiditySide::Maker,
            last_qty: Quantity::from(spend),
            last_px: Price::from("1"),
            commission: Money::from("0 pUSD"),
            taker_fee_basis: None,
            ts_event: UnixNanos::from(2_u64),
        }],
    });
}

#[tokio::test]
async fn test_convert_collateral_ticket_precedes_clob_refresh() {
    let account_id = AccountId::from("POLYMARKET-001");
    let settlement = Arc::new(SettlementRegistry::new(account_id));
    let collateral = Arc::new(Mutex::new(CollateralLocks::new(true)));

    {
        let mut locks = collateral.lock();
        let ticket = locks.begin_refresh(&settlement);
        locks
            .apply_refresh(ticket, Money::from("40 pUSD"), UnixNanos::from(1_u64))
            .unwrap();
        locks.note_buy_spend(
            TradeId::from("buy-1"),
            Money::from("15 pUSD"),
            UnixNanos::from(2_u64),
            false,
        );
    }
    admit_buy_trade(&settlement, "buy-1", "15", PolymarketTradeStatus::Matched);

    let collateral_updates = Arc::new(AtomicUsize::new(0));
    let router = Router::new()
        .route(
            "/balance-allowance/update",
            get({
                let settlement = Arc::clone(&settlement);
                let collateral_updates = Arc::clone(&collateral_updates);
                move |Query(params): Query<HashMap<String, String>>| {
                    let settlement = Arc::clone(&settlement);
                    let collateral_updates = Arc::clone(&collateral_updates);
                    async move {
                        if params.get("asset_type").map(String::as_str) == Some("COLLATERAL") {
                            collateral_updates.fetch_add(1, Ordering::AcqRel);
                            // Confirm the BUY fill after CLOB started refreshing chain state
                            admit_buy_trade(
                                &settlement,
                                "buy-1",
                                "15",
                                PolymarketTradeStatus::Confirmed,
                            );
                        }
                        (StatusCode::OK, Json(json!({}))).into_response()
                    }
                }
            }),
        )
        .route(
            "/balance-allowance",
            get(|| async { Json(json!({"balance": "50000000"})) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::runtime::Handle::current()
        .spawn(async move { axum::serve(listener, router).await.unwrap() });

    let credential =
        Credential::new("test-key".into(), "dGVzdA==".into(), "test-pass".into()).unwrap();
    let http_client = PolymarketClobHttpClient::new(
        credential,
        "0x1111111111111111111111111111111111111111".to_string(),
        Some(format!("http://{addr}")),
        5,
    )
    .unwrap();

    let mut emitter = ExecutionEventEmitter::new(
        get_atomic_clock_realtime(),
        TraderId::from("TRADER-001"),
        account_id,
        AccountType::Cash,
        Some(Currency::pUSD()),
    );
    let (sender, mut events) = tokio::sync::mpsc::unbounded_channel();
    emitter.set_sender(sender);

    let state = Arc::new(PositionReconciliation {
        account_id,
        deposit_wallet: Address::ZERO,
        inner: Mutex::new(ReconciliationInner {
            active: true,
            ..ReconciliationInner::default()
        }),
        relayer: Mutex::new(None),
        http_client: Some(http_client),
        signature_type: PolymarketSignatureType::Poly1271,
        token_instruments: Arc::new(AtomicMap::new()),
        load_ids: None,
        cached_positions: Mutex::new(AHashMap::new()),
        collateral_locks: Arc::clone(&collateral),
        settlement: Arc::clone(&settlement),
        emitter,
    });

    let nrm = parse_bytes32(&format!("0x{}00", "aa".repeat(31)), "neg_risk_market_id").unwrap();
    let mut guard = state
        .begin_operation(PositionOperationRequest::Convert(ConvertRequest {
            group: ConvertGroup::V1 {
                neg_risk_market_id: nrm,
                burned_conditions: AHashSet::new(),
            },
            market_version: "v1",
            burned_condition_ids: Vec::new(),
            burned_legs: vec![
                TrackedPositionLeg {
                    instrument_id: InstrumentId::from("0x11-no0.POLYMARKET"),
                    token_id: "11".to_string(),
                    asset_type: AssetType::Conditional,
                },
                TrackedPositionLeg {
                    instrument_id: InstrumentId::from("0x12-no1.POLYMARKET"),
                    token_id: "12".to_string(),
                    asset_type: AssetType::Conditional,
                },
            ],
            amount: dec!(10),
            pusd_credit: dec!(10),
        }))
        .unwrap();

    guard
        .finish(
            "tx-convert-happens-before",
            &RelayerTransactionState::Confirmed,
            None,
        )
        .await;

    assert_eq!(collateral_updates.load(Ordering::Acquire), 1);
    assert_eq!(
        state.inner.lock().operations[&1].phase,
        OperationPhase::Completed
    );

    let mut account_balance = None;

    while let Ok(event) = events.try_recv() {
        if let ExecutionEvent::Account(acc) = event {
            account_balance = Some(acc.balances[0]);
        }
    }

    let balance = account_balance.expect("expected AccountState event");
    assert_eq!(balance.total, Money::from("50 pUSD"));
    assert_eq!(balance.locked, Money::from("15 pUSD"));
    assert_eq!(balance.free, Money::from("35 pUSD"));

    server.abort();
}

#[rstest::rstest]
#[case::retry_succeeds(1, true)]
#[case::retry_exhausted(2, false)]
#[tokio::test]
async fn test_convert_superseded_collateral_refresh_retry_and_exhaustion(
    #[case] supersede_count: usize,
    #[case] expect_completed: bool,
) {
    let account_id = AccountId::from("POLYMARKET-001");
    let nrm_hex = format!("0x{}00", "aa".repeat(31));
    let nrm_bytes = parse_bytes32(&nrm_hex, "neg_risk_market_id").unwrap();
    let cid0 = format!("0x{}00", "11".repeat(31));
    let cid1 = format!("0x{}01", "11".repeat(31));
    let cid2 = format!("0x{}02", "11".repeat(31));

    let make_bo = |cid: &str, token: &str, outcome: &str, idx: u8| {
        let mut bo = binary_option();
        bo.id = InstrumentId::from(format!("{cid}-{token}.POLYMARKET").as_str());
        bo.raw_symbol = Symbol::from(token);
        bo.outcome = Some(Ustr::from(outcome));
        bo.info = Some(Params::new(
            [
                (MARKET_VERSION_KEY.to_string(), json!("v1")),
                ("condition_id".to_string(), json!(cid)),
                (
                    "question_id".to_string(),
                    json!(format!("0x{}{idx:02x}", "aa".repeat(31))),
                ),
            ]
            .into(),
        ));
        InstrumentAny::BinaryOption(bo)
    };

    let token_instruments = Arc::new(AtomicMap::new());
    let no0 = make_bo(&cid0, "101", "No", 0);
    let no1 = make_bo(&cid1, "201", "No", 1);
    let yes2 = make_bo(&cid2, "300", "Yes", 2);
    let no0_id = no0.id();
    let no1_id = no1.id();
    let yes2_id = yes2.id();
    token_instruments.insert(Ustr::from("101"), no0);
    token_instruments.insert(Ustr::from("201"), no1);
    token_instruments.insert(Ustr::from("300"), yes2);

    let settlement = Arc::new(SettlementRegistry::new(account_id));
    let collateral = Arc::new(Mutex::new(CollateralLocks::new(true)));
    {
        let mut locks = collateral.lock();
        let ticket = locks.begin_refresh(&settlement);
        locks
            .apply_refresh(ticket, Money::from("40 pUSD"), UnixNanos::from(1_u64))
            .unwrap();
    }

    let collateral_updates = Arc::new(AtomicUsize::new(0));
    let router = Router::new()
        .route(
            "/balance-allowance/update",
            get({
                let collateral = Arc::clone(&collateral);
                let settlement = Arc::clone(&settlement);
                let collateral_updates = Arc::clone(&collateral_updates);
                move |Query(params): Query<HashMap<String, String>>| {
                    let collateral = Arc::clone(&collateral);
                    let settlement = Arc::clone(&settlement);
                    let collateral_updates = Arc::clone(&collateral_updates);
                    async move {
                        if params.get("asset_type").map(String::as_str) == Some("COLLATERAL") {
                            let call = collateral_updates.fetch_add(1, Ordering::AcqRel) + 1;

                            if call <= supersede_count {
                                let mut locks = collateral.lock();
                                let concurrent_ticket = locks.begin_refresh(&settlement);
                                locks
                                    .apply_refresh(
                                        concurrent_ticket,
                                        Money::from("45 pUSD"),
                                        UnixNanos::from(call as u64 + 1),
                                    )
                                    .unwrap();
                            }
                        }
                        (StatusCode::OK, Json(json!({}))).into_response()
                    }
                }
            }),
        )
        .route(
            "/balance-allowance",
            get(|| async { Json(json!({"balance": "50000000"})) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::runtime::Handle::current()
        .spawn(async move { axum::serve(listener, router).await.unwrap() });

    let credential =
        Credential::new("test-key".into(), "dGVzdA==".into(), "test-pass".into()).unwrap();
    let http_client = PolymarketClobHttpClient::new(
        credential,
        "0x1111111111111111111111111111111111111111".to_string(),
        Some(format!("http://{addr}")),
        5,
    )
    .unwrap();

    let mut emitter = ExecutionEventEmitter::new(
        get_atomic_clock_realtime(),
        TraderId::from("TRADER-001"),
        account_id,
        AccountType::Cash,
        Some(Currency::pUSD()),
    );
    let (sender, mut events) = tokio::sync::mpsc::unbounded_channel();
    emitter.set_sender(sender);

    let state = Arc::new(PositionReconciliation {
        account_id,
        deposit_wallet: Address::ZERO,
        inner: Mutex::new(ReconciliationInner {
            active: true,
            ..ReconciliationInner::default()
        }),
        relayer: Mutex::new(None),
        http_client: Some(http_client),
        signature_type: PolymarketSignatureType::Poly1271,
        token_instruments,
        load_ids: None,
        cached_positions: Mutex::new(AHashMap::from([
            (
                no0_id,
                CachedPositionSnapshot {
                    quantity: dec!(10),
                    avg_px_open: Some(dec!(0.60)),
                },
            ),
            (
                no1_id,
                CachedPositionSnapshot {
                    quantity: dec!(10),
                    avg_px_open: Some(dec!(0.70)),
                },
            ),
        ])),
        collateral_locks: Arc::clone(&collateral),
        settlement: Arc::clone(&settlement),
        emitter,
    });

    let burned_conditions = AHashSet::from([
        parse_bytes32(&cid0, "condition_id").unwrap(),
        parse_bytes32(&cid1, "condition_id").unwrap(),
    ]);
    let mut guard = state
        .begin_operation(PositionOperationRequest::Convert(ConvertRequest {
            group: ConvertGroup::V1 {
                neg_risk_market_id: nrm_bytes,
                burned_conditions,
            },
            market_version: "v1",
            burned_condition_ids: vec![cid0.clone(), cid1.clone()],
            burned_legs: vec![
                TrackedPositionLeg {
                    instrument_id: no0_id,
                    token_id: "101".to_string(),
                    asset_type: AssetType::Conditional,
                },
                TrackedPositionLeg {
                    instrument_id: no1_id,
                    token_id: "201".to_string(),
                    asset_type: AssetType::Conditional,
                },
            ],
            amount: dec!(10),
            pusd_credit: dec!(10),
        }))
        .unwrap();

    guard
        .finish(
            "tx-convert-superseded",
            &RelayerTransactionState::Confirmed,
            None,
        )
        .await;

    assert_eq!(collateral_updates.load(Ordering::Acquire), 2);

    let mut account_states = 0;
    let mut fills = 0;
    let mut signals = 0;

    while let Ok(event) = events.try_recv() {
        match event {
            ExecutionEvent::Account(_) => account_states += 1,
            ExecutionEvent::Report(ExecutionReport::Fill(_)) => fills += 1,
            ExecutionEvent::Data(data) => {
                let signal = data
                    .data
                    .as_ref()
                    .as_any()
                    .downcast_ref::<Signal>()
                    .expect("expected convert signal");
                assert_eq!(signal.name.as_str(), CONVERT_SIGNAL_NAME);
                signals += 1;
            }
            _ => panic!("unexpected event"),
        }
    }

    if expect_completed {
        let inner = state.inner.lock();
        assert_eq!(inner.operations[&1].phase, OperationPhase::Completed);
        assert!(
            inner
                .completed_transactions
                .contains("tx-convert-superseded")
        );
        assert_eq!(account_states, 1);
        assert_eq!(fills, 3);
        assert_eq!(signals, 1);
        assert_eq!(state.cached_positions.lock()[&yes2_id].quantity, dec!(10));
    } else {
        let inner = state.inner.lock();
        assert_eq!(inner.operations[&1].phase, OperationPhase::Confirmed);
        assert!(inner.completed_transactions.is_empty());
        assert_eq!(account_states, 0);
        assert_eq!(fills, 0);
        assert_eq!(signals, 0);
        assert!(!state.cached_positions.lock().contains_key(&yes2_id));
    }

    server.abort();
}

#[tokio::test]
async fn test_split_debit_rolls_back_atomically_when_emitter_fails() {
    let account_id = AccountId::from("POLYMARKET-001");
    let yes_leg = TrackedPositionLeg {
        instrument_id: InstrumentId::from("0xabc-1.POLYMARKET"),
        token_id: "1".to_string(),
        asset_type: AssetType::Conditional,
    };
    let no_leg = TrackedPositionLeg {
        instrument_id: InstrumentId::from("0xabc-2.POLYMARKET"),
        token_id: "2".to_string(),
        asset_type: AssetType::Conditional,
    };
    let token_instruments = Arc::new(AtomicMap::new());

    for (token, outcome) in [("1", "Yes"), ("2", "No")] {
        let mut bo = binary_option();
        bo.id = InstrumentId::from(format!("0xabc-{token}.POLYMARKET").as_str());
        bo.raw_symbol = Symbol::from(token);
        bo.outcome = Some(Ustr::from(outcome));
        token_instruments.insert(Ustr::from(token), InstrumentAny::BinaryOption(bo));
    }

    let settlement = Arc::new(SettlementRegistry::new(account_id));
    let collateral = Arc::new(Mutex::new(CollateralLocks::new(true)));
    {
        let mut locks = collateral.lock();
        let ticket = locks.begin_refresh(&settlement);
        locks
            .apply_refresh(ticket, Money::from("100 pUSD"), UnixNanos::from(1_u64))
            .unwrap();
    }

    // Emitter with a closed channel causes before_commit to fail
    let mut emitter = ExecutionEventEmitter::new(
        get_atomic_clock_realtime(),
        TraderId::from("TRADER-001"),
        account_id,
        AccountType::Cash,
        Some(Currency::pUSD()),
    );
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    emitter.set_sender(sender);
    drop(receiver);

    let state = Arc::new(PositionReconciliation {
        account_id,
        deposit_wallet: Address::ZERO,
        inner: Mutex::new(ReconciliationInner {
            active: true,
            ..ReconciliationInner::default()
        }),
        relayer: Mutex::new(None),
        http_client: None,
        signature_type: PolymarketSignatureType::Poly1271,
        token_instruments,
        load_ids: None,
        cached_positions: Mutex::new(AHashMap::new()),
        collateral_locks: Arc::clone(&collateral),
        settlement: Arc::clone(&settlement),
        emitter,
    });

    let mut guard = state
        .begin_operation(PositionOperationRequest::Split(SplitRequest {
            condition_id: "0xabc".to_string(),
            legs: vec![yes_leg, no_leg],
            amount: dec!(10),
        }))
        .unwrap();

    guard
        .finish(
            "tx-split-closed-emitter",
            &RelayerTransactionState::Confirmed,
            None,
        )
        .await;

    {
        let inner = state.inner.lock();
        assert_eq!(inner.operations[&1].phase, OperationPhase::Confirmed);
        assert!(inner.completed_transactions.is_empty());
    }
    assert!(state.cached_positions.lock().is_empty());

    let locks = collateral.lock();
    assert!(!locks.has_local_position_overlay());
    assert_eq!(
        locks
            .available_for_market_buy(Money::from("100 pUSD"), &AHashSet::new())
            .unwrap(),
        dec!(100),
    );
}

#[rstest::rstest]
fn test_discover_convert_minted_legs_skips_v2_synthetic_other() {
    let token_instruments = Arc::new(AtomicMap::new());
    let make_v2_cid = |idx: u16| {
        let mut bytes = [0x66_u8; 31];
        bytes[0] = 2;
        bytes[17..19].copy_from_slice(&3_u16.to_be_bytes());
        bytes[29..31].copy_from_slice(&idx.to_be_bytes());
        format!("0x{}00", alloy_primitives::hex::encode(bytes))
    };

    let cid0 = make_v2_cid(0);
    let cid1 = make_v2_cid(1);
    let cid_other = make_v2_cid(3);
    let parsed0 = parse_v2_neg_risk_condition(&cid0).unwrap();

    for cid in [&cid1, &cid_other] {
        let parsed = parse_v2_neg_risk_condition(cid).unwrap();
        let yes_pos: U256 = U256::from_be_slice(parsed.condition_id.as_slice()) << 8;
        let token = yes_pos.to_string();
        let mut bo = binary_option();
        bo.id = InstrumentId::from(format!("{cid}-{token}.POLYMARKET").as_str());
        bo.raw_symbol = Symbol::from(token.as_str());
        bo.outcome = Some(Ustr::from("Yes"));
        bo.info = Some(Params::new(
            [
                (MARKET_VERSION_KEY.to_string(), json!(MARKET_VERSION_V2)),
                ("condition_id".to_string(), json!(cid)),
            ]
            .into(),
        ));
        token_instruments.insert(Ustr::from(&token), InstrumentAny::BinaryOption(bo));
    }

    let minted = discover_convert_minted_legs(
        &token_instruments,
        None,
        &ConvertGroup::V2 {
            event_id: parsed0.event_id,
            burned_conditions: AHashSet::from([parsed0.condition_id]),
        },
    );

    assert_eq!(minted.len(), 1);
    assert!(minted[0].instrument_id.to_string().starts_with(&cid1));
}

#[rstest::rstest]
#[case::full(dec!(10), 40_000_000, Decimal::ZERO)]
#[case::partial(dec!(6), 36_000_000, dec!(4))]
#[tokio::test]
async fn test_merge_projects_burn_fills_at_half_dollar_and_refreshes_collateral(
    #[case] merge_amount: Decimal,
    #[case] post_merge_collateral_raw: u64,
    #[case] expected_remaining: Decimal,
) {
    let account_id = AccountId::from("POLYMARKET-001");
    let cid = format!("0x{}", "cc".repeat(32));
    let yes_id = InstrumentId::from(format!("{cid}-101.POLYMARKET").as_str());
    let no_id = InstrumentId::from(format!("{cid}-102.POLYMARKET").as_str());
    let legs = vec![
        TrackedPositionLeg {
            instrument_id: yes_id,
            token_id: "101".to_string(),
            asset_type: AssetType::Conditional,
        },
        TrackedPositionLeg {
            instrument_id: no_id,
            token_id: "102".to_string(),
            asset_type: AssetType::Conditional,
        },
    ];

    let token_instruments = Arc::new(AtomicMap::new());

    for (token, outcome) in [("101", "Yes"), ("102", "No")] {
        let mut bo = binary_option();
        bo.id = InstrumentId::from(format!("{cid}-{token}.POLYMARKET").as_str());
        bo.raw_symbol = Symbol::from(token);
        bo.outcome = Some(Ustr::from(outcome));
        token_instruments.insert(Ustr::from(token), InstrumentAny::BinaryOption(bo));
    }

    let recorded_updates = Arc::new(Mutex::new(Vec::<HashMap<String, String>>::new()));
    let router =
        Router::new()
            .route(
                "/balance-allowance/update",
                get({
                    let recorded_updates = Arc::clone(&recorded_updates);
                    move |Query(params): Query<HashMap<String, String>>| {
                        let recorded_updates = Arc::clone(&recorded_updates);
                        async move {
                            recorded_updates.lock().push(params);
                            (StatusCode::OK, Json(json!({}))).into_response()
                        }
                    }
                }),
            )
            .route(
                "/balance-allowance",
                get(move || async move {
                    Json(json!({"balance": post_merge_collateral_raw.to_string()}))
                }),
            );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::runtime::Handle::current()
        .spawn(async move { axum::serve(listener, router).await.unwrap() });

    let credential =
        Credential::new("test-key".into(), "dGVzdA==".into(), "test-pass".into()).unwrap();
    let http_client = PolymarketClobHttpClient::new(
        credential,
        "0x1111111111111111111111111111111111111111".to_string(),
        Some(format!("http://{addr}")),
        5,
    )
    .unwrap();

    let settlement = Arc::new(SettlementRegistry::new(account_id));
    let collateral = Arc::new(Mutex::new(CollateralLocks::new(true)));
    {
        let mut locks = collateral.lock();
        let ticket = locks.begin_refresh(&settlement);
        locks
            .apply_refresh(ticket, Money::from("30 pUSD"), UnixNanos::from(1_u64))
            .unwrap();
    }

    let mut emitter = ExecutionEventEmitter::new(
        get_atomic_clock_realtime(),
        TraderId::from("TRADER-001"),
        account_id,
        AccountType::Cash,
        Some(Currency::pUSD()),
    );
    let (sender, mut events) = tokio::sync::mpsc::unbounded_channel();
    emitter.set_sender(sender);

    let state = Arc::new(PositionReconciliation {
        account_id,
        deposit_wallet: Address::ZERO,
        inner: Mutex::new(ReconciliationInner {
            active: true,
            ..ReconciliationInner::default()
        }),
        relayer: Mutex::new(None),
        http_client: Some(http_client),
        signature_type: PolymarketSignatureType::Poly1271,
        token_instruments,
        load_ids: None,
        cached_positions: Mutex::new(AHashMap::from([
            (
                yes_id,
                CachedPositionSnapshot {
                    quantity: dec!(10),
                    avg_px_open: Some(dec!(0.42)),
                },
            ),
            (
                no_id,
                CachedPositionSnapshot {
                    quantity: dec!(10),
                    avg_px_open: Some(dec!(0.48)),
                },
            ),
        ])),
        collateral_locks: Arc::clone(&collateral),
        settlement: Arc::clone(&settlement),
        emitter,
    });

    let mut guard = state
        .begin_operation(PositionOperationRequest::Merge(MergeRequest {
            condition_id: cid.clone(),
            legs,
            amount: merge_amount,
        }))
        .unwrap();

    guard
        .finish("tx-merge-1", &RelayerTransactionState::Confirmed, None)
        .await;

    {
        let inner = state.inner.lock();
        assert_eq!(inner.operations[&1].phase, OperationPhase::Completed);
        assert!(inner.completed_transactions.contains("tx-merge-1"));
    }

    let updates = recorded_updates.lock().clone();
    assert!(updates.iter().any(|q| {
        q.get("asset_type").map(String::as_str) == Some("CONDITIONAL")
            && q.get("token_id").map(String::as_str) == Some("101")
    }));
    assert!(updates.iter().any(|q| {
        q.get("asset_type").map(String::as_str) == Some("CONDITIONAL")
            && q.get("token_id").map(String::as_str) == Some("102")
    }));
    assert!(
        updates
            .iter()
            .any(|q| q.get("asset_type").map(String::as_str) == Some("COLLATERAL"))
    );

    let mut order_log = Vec::new();
    let mut account_total = None;
    let mut fills = Vec::new();
    let mut signal_payload = None;

    while let Ok(event) = events.try_recv() {
        match event {
            ExecutionEvent::Account(acc) => {
                order_log.push("account");
                account_total = Some(acc.balances[0].total.as_decimal());
            }
            ExecutionEvent::Report(ExecutionReport::Fill(report)) => {
                order_log.push("fill");
                fills.push(*report);
            }
            ExecutionEvent::Data(data) => {
                order_log.push("signal");
                let signal = data
                    .data
                    .as_ref()
                    .as_any()
                    .downcast_ref::<Signal>()
                    .expect("expected merge completion signal");
                assert_eq!(signal.name.as_str(), MERGE_SIGNAL_NAME);
                signal_payload =
                    Some(serde_json::from_str::<serde_json::Value>(&signal.value).unwrap());
            }
            _ => panic!("unexpected merge application event"),
        }
    }

    assert_eq!(order_log, vec!["account", "fill", "fill", "signal"]);
    assert_eq!(
        account_total,
        Some(Decimal::from(post_merge_collateral_raw) / dec!(1_000_000))
    );

    assert_eq!(fills.len(), 2);
    for (fill, leg_id) in fills.iter().zip([yes_id, no_id]) {
        assert_eq!(fill.instrument_id, leg_id);
        assert_eq!(fill.order_side, OrderSide::Sell);
        assert_eq!(fill.last_qty.as_decimal(), merge_amount);
        assert_eq!(fill.last_px.as_decimal(), dec!(0.50));
        assert_eq!(
            fill.trade_id,
            position_operation_trade_id(account_id, "tx-merge-1", leg_id, OrderSide::Sell)
        );
    }

    let payload = signal_payload.expect("expected merge signal payload");
    assert_eq!(payload["account_id"], account_id.to_string());
    assert_eq!(payload["condition_id"], cid);
    assert_eq!(payload["transaction_id"], "tx-merge-1");
    assert_eq!(payload["pusd_delta"], merge_amount.to_string());
    assert_eq!(
        payload["legs"],
        json!([
            {
                "instrument_id": yes_id.to_string(),
                "quantity_delta": (-merge_amount).to_string(),
            },
            {
                "instrument_id": no_id.to_string(),
                "quantity_delta": (-merge_amount).to_string(),
            },
        ])
    );

    let cached = state.cached_positions.lock();

    if expected_remaining.is_zero() {
        assert!(cached.is_empty());
    } else {
        assert_eq!(
            cached[&yes_id],
            CachedPositionSnapshot {
                quantity: expected_remaining,
                avg_px_open: Some(dec!(0.42)),
            }
        );
        assert_eq!(
            cached[&no_id],
            CachedPositionSnapshot {
                quantity: expected_remaining,
                avg_px_open: Some(dec!(0.48)),
            }
        );
    }

    server.abort();
}

#[tokio::test]
async fn test_merge_clamps_burn_fills_when_cached_quantity_is_partial_or_absent() {
    let account_id = AccountId::from("POLYMARKET-001");
    let cid = format!("0x{}", "dd".repeat(32));
    let yes_id = InstrumentId::from(format!("{cid}-201.POLYMARKET").as_str());
    let no_id = InstrumentId::from(format!("{cid}-202.POLYMARKET").as_str());
    let legs = vec![
        TrackedPositionLeg {
            instrument_id: yes_id,
            token_id: "201".to_string(),
            asset_type: AssetType::Conditional,
        },
        TrackedPositionLeg {
            instrument_id: no_id,
            token_id: "202".to_string(),
            asset_type: AssetType::Conditional,
        },
    ];

    let token_instruments = Arc::new(AtomicMap::new());

    for (token, outcome) in [("201", "Yes"), ("202", "No")] {
        let mut bo = binary_option();
        bo.id = InstrumentId::from(format!("{cid}-{token}.POLYMARKET").as_str());
        bo.raw_symbol = Symbol::from(token);
        bo.outcome = Some(Ustr::from(outcome));
        token_instruments.insert(Ustr::from(token), InstrumentAny::BinaryOption(bo));
    }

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

    // YES has 4 shares cached (< merge amount 10); NO is absent (0 cached)
    let state = Arc::new(PositionReconciliation {
        account_id,
        deposit_wallet: Address::ZERO,
        inner: Mutex::new(ReconciliationInner {
            active: true,
            ..ReconciliationInner::default()
        }),
        relayer: Mutex::new(None),
        http_client: None,
        signature_type: PolymarketSignatureType::Poly1271,
        token_instruments,
        load_ids: None,
        cached_positions: Mutex::new(AHashMap::from([(
            yes_id,
            CachedPositionSnapshot {
                quantity: dec!(4),
                avg_px_open: Some(dec!(0.42)),
            },
        )])),
        collateral_locks: collateral,
        settlement,
        emitter,
    });

    let mut guard = state
        .begin_operation(PositionOperationRequest::Merge(MergeRequest {
            condition_id: cid,
            legs,
            amount: dec!(10),
        }))
        .unwrap();

    guard
        .finish("tx-merge-clamp", &RelayerTransactionState::Confirmed, None)
        .await;

    let mut fills = Vec::new();
    let mut signal_payload = None;

    while let Ok(event) = events.try_recv() {
        match event {
            ExecutionEvent::Report(ExecutionReport::Fill(report)) => {
                assert!(signal_payload.is_none());
                fills.push(*report);
            }
            ExecutionEvent::Data(data) => {
                let signal = data
                    .data
                    .as_ref()
                    .as_any()
                    .downcast_ref::<Signal>()
                    .expect("expected merge completion signal");
                assert_eq!(signal.name.as_str(), MERGE_SIGNAL_NAME);
                signal_payload =
                    Some(serde_json::from_str::<serde_json::Value>(&signal.value).unwrap());
            }
            _ => panic!("unexpected event"),
        }
    }

    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].instrument_id, yes_id);
    assert_eq!(fills[0].order_side, OrderSide::Sell);
    assert_eq!(fills[0].last_qty.as_decimal(), dec!(4));
    assert_eq!(fills[0].last_px.as_decimal(), dec!(0.50));

    let payload = signal_payload.expect("expected merge signal payload");
    assert_eq!(payload["pusd_delta"], "10");
    assert_eq!(
        payload["legs"],
        json!([
            {"instrument_id": yes_id.to_string(), "quantity_delta": "-10"},
            {"instrument_id": no_id.to_string(), "quantity_delta": "-10"},
        ])
    );
    assert!(state.cached_positions.lock().is_empty());
}

#[tokio::test]
async fn test_merge_defers_signal_when_clob_refresh_fails_until_periodic_retry() {
    let fail_updates = Arc::new(AtomicBool::new(true));
    let router = Router::new()
        .route(
            "/balance-allowance/update",
            get({
                let fail = Arc::clone(&fail_updates);
                move || {
                    let fail = Arc::clone(&fail);
                    async move {
                        if fail.load(Ordering::Acquire) {
                            (
                                StatusCode::SERVICE_UNAVAILABLE,
                                Json(json!({"error": "busy"})),
                            )
                                .into_response()
                        } else {
                            (StatusCode::OK, Json(json!({}))).into_response()
                        }
                    }
                }
            }),
        )
        .route(
            "/balance-allowance",
            get(|| async { Json(json!({"balance": "40000000"})) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::runtime::Handle::current()
        .spawn(async move { axum::serve(listener, router).await.unwrap() });

    let account_id = AccountId::from("POLYMARKET-001");
    let cid = format!("0x{}", "ee".repeat(32));
    let yes_id = InstrumentId::from(format!("{cid}-301.POLYMARKET").as_str());
    let no_id = InstrumentId::from(format!("{cid}-302.POLYMARKET").as_str());
    let legs = vec![
        TrackedPositionLeg {
            instrument_id: yes_id,
            token_id: "301".to_string(),
            asset_type: AssetType::Conditional,
        },
        TrackedPositionLeg {
            instrument_id: no_id,
            token_id: "302".to_string(),
            asset_type: AssetType::Conditional,
        },
    ];

    let token_instruments = Arc::new(AtomicMap::new());

    for (token, outcome) in [("301", "Yes"), ("302", "No")] {
        let mut bo = binary_option();
        bo.id = InstrumentId::from(format!("{cid}-{token}.POLYMARKET").as_str());
        bo.raw_symbol = Symbol::from(token);
        bo.outcome = Some(Ustr::from(outcome));
        token_instruments.insert(Ustr::from(token), InstrumentAny::BinaryOption(bo));
    }

    let credential =
        Credential::new("test-key".into(), "dGVzdA==".into(), "test-pass".into()).unwrap();
    let http_client = PolymarketClobHttpClient::new(
        credential,
        "0x1111111111111111111111111111111111111111".to_string(),
        Some(format!("http://{addr}")),
        5,
    )
    .unwrap();

    let settlement = Arc::new(SettlementRegistry::new(account_id));
    let collateral = Arc::new(Mutex::new(CollateralLocks::new(true)));
    {
        let mut locks = collateral.lock();
        let ticket = locks.begin_refresh(&settlement);
        locks
            .apply_refresh(ticket, Money::from("30 pUSD"), UnixNanos::from(1_u64))
            .unwrap();
    }

    let mut emitter = ExecutionEventEmitter::new(
        get_atomic_clock_realtime(),
        TraderId::from("TRADER-001"),
        account_id,
        AccountType::Cash,
        Some(Currency::pUSD()),
    );
    let (sender, mut events) = tokio::sync::mpsc::unbounded_channel();
    emitter.set_sender(sender);

    let state = Arc::new(PositionReconciliation {
        account_id,
        deposit_wallet: Address::ZERO,
        inner: Mutex::new(ReconciliationInner {
            active: true,
            ..ReconciliationInner::default()
        }),
        relayer: Mutex::new(None),
        http_client: Some(http_client),
        signature_type: PolymarketSignatureType::Poly1271,
        token_instruments,
        load_ids: None,
        cached_positions: Mutex::new(AHashMap::from([
            (
                yes_id,
                CachedPositionSnapshot {
                    quantity: dec!(10),
                    avg_px_open: Some(dec!(0.42)),
                },
            ),
            (
                no_id,
                CachedPositionSnapshot {
                    quantity: dec!(10),
                    avg_px_open: Some(dec!(0.48)),
                },
            ),
        ])),
        collateral_locks: Arc::clone(&collateral),
        settlement: Arc::clone(&settlement),
        emitter,
    });

    let mut guard = state
        .begin_operation(PositionOperationRequest::Merge(MergeRequest {
            condition_id: cid,
            legs,
            amount: dec!(10),
        }))
        .unwrap();

    // Confirm while CLOB /balance-allowance/update fails -> stays Confirmed with zero events
    guard
        .finish("tx-merge-retry", &RelayerTransactionState::Confirmed, None)
        .await;
    assert_eq!(
        state.inner.lock().operations[&1].phase,
        OperationPhase::Confirmed
    );
    assert!(state.inner.lock().completed_transactions.is_empty());
    assert!(events.try_recv().is_err());

    // Restore CLOB updates -> periodic begin_report retries and completes once
    fail_updates.store(false, Ordering::Release);
    let gate = state.begin_report(UUID4::new()).await;
    assert_eq!(
        state.inner.lock().operations[&1].phase,
        OperationPhase::Completed
    );
    assert_eq!(gate.legs.len(), 2);
    assert!(
        state
            .inner
            .lock()
            .completed_transactions
            .contains("tx-merge-retry")
    );

    let mut account_states = 0;
    let mut fills = 0;
    let mut signals = 0;

    while let Ok(event) = events.try_recv() {
        match event {
            ExecutionEvent::Account(acc) => {
                assert_eq!(acc.balances[0].total, Money::from("40 pUSD"));
                account_states += 1;
            }
            ExecutionEvent::Report(ExecutionReport::Fill(report)) => {
                assert_eq!(report.order_side, OrderSide::Sell);
                assert_eq!(report.last_px.as_decimal(), dec!(0.50));
                fills += 1;
            }
            ExecutionEvent::Data(data) => {
                let signal = data
                    .data
                    .as_ref()
                    .as_any()
                    .downcast_ref::<Signal>()
                    .expect("expected merge completion signal");
                assert_eq!(signal.name.as_str(), MERGE_SIGNAL_NAME);
                signals += 1;
            }
            _ => panic!("unexpected event"),
        }
    }

    assert_eq!(account_states, 1);
    assert_eq!(fills, 2);
    assert_eq!(signals, 1);

    // Subsequent begin_report must not duplicate events
    state.begin_report(UUID4::new()).await;
    assert!(events.try_recv().is_err());

    server.abort();
}

#[rstest::rstest]
#[tokio::test]
async fn test_position_op_failed_signal_emits_once_on_immediate_fast_path_and_periodic_failures() {
    use axum::extract::Path;

    let responses = Arc::new(Mutex::new(
        HashMap::<String, (StatusCode, serde_json::Value)>::from([
            (
                "tx-fast-invalid".to_string(),
                (
                    StatusCode::OK,
                    json!({
                        "transaction_id": "tx-fast-invalid",
                        "state": "STATE_INVALID",
                        "error_msg": "bad nonce"
                    }),
                ),
            ),
            (
                "tx-fast-query-err".to_string(),
                (
                    StatusCode::NOT_FOUND,
                    json!({"error": "transaction not found"}),
                ),
            ),
            (
                "tx-periodic-failed".to_string(),
                (
                    StatusCode::OK,
                    json!({
                        "transaction_id": "tx-periodic-failed",
                        "state": "STATE_FAILED",
                        "error_msg": "out of gas"
                    }),
                ),
            ),
            (
                "tx-periodic-query-err".to_string(),
                (
                    StatusCode::BAD_REQUEST,
                    json!({"error": "malformed transaction id"}),
                ),
            ),
        ]),
    ));

    let router = Router::new().route(
        "/v1/account/transactions/{id}",
        get({
            let responses = Arc::clone(&responses);
            move |Path(id): Path<String>| {
                let responses = Arc::clone(&responses);
                async move {
                    let (status, body) = responses.lock().get(&id).cloned().unwrap_or((
                        StatusCode::OK,
                        json!({"transaction_id": id, "state": "STATE_NEW"}),
                    ));
                    (status, Json(body)).into_response()
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::runtime::Handle::current()
        .spawn(async move { axum::serve(listener, router).await.unwrap() });

    let relayer = PolymarketRelayerHttpClient::new(
        RelayerApiKey::new(
            "relayer-key".into(),
            "0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266",
        )
        .unwrap(),
        Some(format!("http://{addr}")),
        5,
    )
    .unwrap();

    let account_id = AccountId::from("POLYMARKET-001");
    let nrm_hex = format!("0x{}00", "aa".repeat(31));
    let nrm_bytes = parse_bytes32(&nrm_hex, "neg_risk_market_id").unwrap();
    let cid0 = format!("0x{}00", "11".repeat(31));
    let cid1 = format!("0x{}01", "11".repeat(31));
    let split_cid = format!("0x{}", "cc".repeat(32));
    let merge_cid = format!("0x{}", "dd".repeat(32));

    let no0_id = InstrumentId::from(format!("{cid0}-101.POLYMARKET").as_str());
    let no1_id = InstrumentId::from(format!("{cid1}-201.POLYMARKET").as_str());
    let split_yes_id = InstrumentId::from(format!("{split_cid}-301.POLYMARKET").as_str());
    let split_no_id = InstrumentId::from(format!("{split_cid}-302.POLYMARKET").as_str());
    let merge_yes_id = InstrumentId::from(format!("{merge_cid}-401.POLYMARKET").as_str());
    let merge_no_id = InstrumentId::from(format!("{merge_cid}-402.POLYMARKET").as_str());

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

    let state = Arc::new(PositionReconciliation {
        account_id,
        deposit_wallet: Address::ZERO,
        inner: Mutex::new(ReconciliationInner {
            active: true,
            ..ReconciliationInner::default()
        }),
        relayer: Mutex::new(Some(relayer)),
        http_client: None,
        signature_type: PolymarketSignatureType::Poly1271,
        token_instruments: Arc::new(AtomicMap::new()),
        load_ids: None,
        cached_positions: Mutex::new(AHashMap::new()),
        collateral_locks: collateral,
        settlement,
        emitter,
    });

    // Helper to assert that a single failure signal matches expected DataType and JSON payload
    let recv_failed_signal = |events: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>| {
        let event = events
            .try_recv()
            .expect("expected polymarket_position_op_failed signal");
        let ExecutionEvent::Data(data) = event else {
            panic!("expected CustomData signal event");
        };
        assert_eq!(
            data.data_type.type_name(),
            "SignalPolymarket_Position_Op_Failed"
        );
        let signal = data
            .data
            .as_ref()
            .as_any()
            .downcast_ref::<Signal>()
            .expect("expected Signal payload");
        assert_eq!(signal.name.as_str(), FAILED_SIGNAL_NAME);
        assert!(
            events.try_recv().is_err(),
            "expected exactly one failure signal"
        );
        serde_json::from_str::<serde_json::Value>(&signal.value).unwrap()
    };

    // 1. Pre-submit Drop (armed == true) must remain silent and unpause reconciliation
    {
        let _guard = state
            .begin_operation(PositionOperationRequest::Split(SplitRequest {
                condition_id: split_cid.clone(),
                legs: vec![
                    TrackedPositionLeg {
                        instrument_id: split_yes_id,
                        token_id: "301".to_string(),
                        asset_type: AssetType::Conditional,
                    },
                    TrackedPositionLeg {
                        instrument_id: split_no_id,
                        token_id: "302".to_string(),
                        asset_type: AssetType::Conditional,
                    },
                ],
                amount: dec!(5),
            }))
            .unwrap();
    }
    assert!(state.inner.lock().operations.is_empty());
    assert!(events.try_recv().is_err());

    let cmd_after_drop = UUID4::new();
    let rev_after_drop = state.inner.lock().revision;
    state.record_report(
        cmd_after_drop,
        rev_after_drop,
        &AHashSet::new(),
        AHashSet::new(),
    );
    assert!(state.position_reconciliation_is_current(cmd_after_drop, (split_yes_id, account_id)));

    // 2. Immediate finish failure on Convert preserves deterministic burned_condition_ids order
    let burned_conditions = AHashSet::from([
        parse_bytes32(&cid0, "condition_id").unwrap(),
        parse_bytes32(&cid1, "condition_id").unwrap(),
    ]);
    let mut convert_guard = state
        .begin_operation(PositionOperationRequest::Convert(ConvertRequest {
            group: ConvertGroup::V1 {
                neg_risk_market_id: nrm_bytes,
                burned_conditions: burned_conditions.clone(),
            },
            market_version: "v1",
            burned_condition_ids: vec![cid1.clone(), cid0.clone()],
            burned_legs: vec![
                TrackedPositionLeg {
                    instrument_id: no1_id,
                    token_id: "201".to_string(),
                    asset_type: AssetType::Conditional,
                },
                TrackedPositionLeg {
                    instrument_id: no0_id,
                    token_id: "101".to_string(),
                    asset_type: AssetType::Conditional,
                },
            ],
            amount: dec!(25),
            pusd_credit: dec!(25),
        }))
        .unwrap();

    convert_guard
        .finish(
            "tx-imm-failed",
            &RelayerTransactionState::Failed,
            Some("execution reverted"),
        )
        .await;

    let payload = recv_failed_signal(&mut events);
    assert_eq!(payload["account_id"], account_id.to_string());
    assert_eq!(payload["operation"], "convert");
    assert_eq!(payload["transaction_id"], "tx-imm-failed");
    assert_eq!(payload["status"], "STATE_FAILED");
    assert_eq!(payload["error_msg"], "execution reverted");
    assert!(payload["condition_id"].is_null());
    assert_eq!(payload["market_version"], "v1");
    assert_eq!(payload["group_id"], nrm_hex);
    assert_eq!(payload["burned_condition_ids"], json!([cid1, cid0]));
    assert_eq!(payload["amount"], "25");

    let cmd_after_imm = UUID4::new();
    let rev_after_imm = state.inner.lock().revision;
    state.record_report(
        cmd_after_imm,
        rev_after_imm,
        &AHashSet::new(),
        AHashSet::new(),
    );
    assert!(state.position_reconciliation_is_current(cmd_after_imm, (no0_id, account_id)));
    assert!(state.position_reconciliation_is_current(cmd_after_imm, (no1_id, account_id)));

    // Duplicate transaction_id failure must be idempotent (no second signal)
    let mut dup_guard = state
        .begin_operation(PositionOperationRequest::Convert(ConvertRequest {
            group: ConvertGroup::V1 {
                neg_risk_market_id: nrm_bytes,
                burned_conditions,
            },
            market_version: "v1",
            burned_condition_ids: vec![cid1.clone(), cid0.clone()],
            burned_legs: vec![TrackedPositionLeg {
                instrument_id: no1_id,
                token_id: "201".to_string(),
                asset_type: AssetType::Conditional,
            }],
            amount: dec!(25),
            pusd_credit: dec!(25),
        }))
        .unwrap();
    dup_guard
        .finish(
            "tx-imm-failed",
            &RelayerTransactionState::Failed,
            Some("execution reverted"),
        )
        .await;
    assert!(events.try_recv().is_err());

    // 3. FastPath failure (STATE_INVALID) on Split
    let mut fast_split_guard = state
        .begin_operation(PositionOperationRequest::Split(SplitRequest {
            condition_id: split_cid.clone(),
            legs: vec![
                TrackedPositionLeg {
                    instrument_id: split_yes_id,
                    token_id: "301".to_string(),
                    asset_type: AssetType::Conditional,
                },
                TrackedPositionLeg {
                    instrument_id: split_no_id,
                    token_id: "302".to_string(),
                    asset_type: AssetType::Conditional,
                },
            ],
            amount: dec!(10),
        }))
        .unwrap();
    fast_split_guard
        .finish("tx-fast-invalid", &RelayerTransactionState::New, None)
        .await;

    let fast_event = tokio::time::timeout(std::time::Duration::from_secs(5), events.recv())
        .await
        .expect("timed out waiting for fast-path failed signal")
        .expect("channel closed");
    let ExecutionEvent::Data(fast_data) = fast_event else {
        panic!("expected CustomData signal event");
    };
    assert_eq!(
        fast_data.data_type.type_name(),
        "SignalPolymarket_Position_Op_Failed"
    );
    let fast_signal = fast_data
        .data
        .as_ref()
        .as_any()
        .downcast_ref::<Signal>()
        .unwrap();
    assert_eq!(fast_signal.name.as_str(), FAILED_SIGNAL_NAME);
    let fast_payload = serde_json::from_str::<serde_json::Value>(&fast_signal.value).unwrap();
    assert_eq!(fast_payload["operation"], "split");
    assert_eq!(fast_payload["transaction_id"], "tx-fast-invalid");
    assert_eq!(fast_payload["status"], "STATE_INVALID");
    assert_eq!(fast_payload["error_msg"], "bad nonce");
    assert_eq!(fast_payload["condition_id"], split_cid);
    assert!(fast_payload["market_version"].is_null());
    assert!(fast_payload["group_id"].is_null());
    assert!(fast_payload["burned_condition_ids"].is_null());
    assert_eq!(fast_payload["amount"], "10");

    let cmd_after_fast = UUID4::new();
    let rev_after_fast = state.inner.lock().revision;
    state.record_report(
        cmd_after_fast,
        rev_after_fast,
        &AHashSet::new(),
        AHashSet::new(),
    );
    assert!(state.position_reconciliation_is_current(cmd_after_fast, (split_yes_id, account_id)));

    // 4. FastPath non-retryable query error (QUERY_ERROR) on Merge
    let mut fast_merge_guard = state
        .begin_operation(PositionOperationRequest::Merge(MergeRequest {
            condition_id: merge_cid.clone(),
            legs: vec![
                TrackedPositionLeg {
                    instrument_id: merge_yes_id,
                    token_id: "401".to_string(),
                    asset_type: AssetType::Conditional,
                },
                TrackedPositionLeg {
                    instrument_id: merge_no_id,
                    token_id: "402".to_string(),
                    asset_type: AssetType::Conditional,
                },
            ],
            amount: dec!(7),
        }))
        .unwrap();
    fast_merge_guard
        .finish("tx-fast-query-err", &RelayerTransactionState::New, None)
        .await;

    let query_event = tokio::time::timeout(std::time::Duration::from_secs(5), events.recv())
        .await
        .expect("timed out waiting for fast-path query error signal")
        .expect("channel closed");
    let ExecutionEvent::Data(query_data) = query_event else {
        panic!("expected CustomData signal event");
    };
    let query_signal = query_data
        .data
        .as_ref()
        .as_any()
        .downcast_ref::<Signal>()
        .unwrap();
    let query_payload = serde_json::from_str::<serde_json::Value>(&query_signal.value).unwrap();
    assert_eq!(query_payload["operation"], "merge");
    assert_eq!(query_payload["transaction_id"], "tx-fast-query-err");
    assert_eq!(query_payload["status"], "QUERY_ERROR");
    assert!(
        query_payload["error_msg"]
            .as_str()
            .is_some_and(|s| !s.is_empty())
    );
    assert_eq!(query_payload["condition_id"], merge_cid);
    assert_eq!(query_payload["amount"], "7");

    // 5. Periodic failures (STATE_FAILED and non-retryable QUERY_ERROR) via begin_report
    for (tx_id, expected_status, expected_error_substr) in [
        ("tx-periodic-failed", "STATE_FAILED", "out of gas"),
        ("tx-periodic-query-err", "QUERY_ERROR", "400"),
    ] {
        let mut periodic_guard = state
            .begin_operation(PositionOperationRequest::Split(SplitRequest {
                condition_id: split_cid.clone(),
                legs: vec![TrackedPositionLeg {
                    instrument_id: split_yes_id,
                    token_id: "301".to_string(),
                    asset_type: AssetType::Conditional,
                }],
                amount: dec!(3),
            }))
            .unwrap();
        let op_id = periodic_guard.operation_id;
        periodic_guard.armed = false;
        {
            let mut inner = state.inner.lock();
            let op = inner.operations.get_mut(&op_id).unwrap();
            op.phase = OperationPhase::Periodic;
            op.transaction_id = Some(tx_id.to_string());
        }

        let gate = state.begin_report(UUID4::new()).await;
        assert!(gate.legs.is_empty());
        assert!(state.inner.lock().operations.is_empty());

        let periodic_payload = recv_failed_signal(&mut events);
        assert_eq!(periodic_payload["transaction_id"], tx_id);
        assert_eq!(periodic_payload["status"], expected_status);
        assert!(
            periodic_payload["error_msg"]
                .as_str()
                .is_some_and(|msg| msg.contains(expected_error_substr)),
            "unexpected error_msg: {}",
            periodic_payload["error_msg"],
        );

        state.record_report(
            gate.command_id,
            gate.revision,
            &AHashSet::new(),
            AHashSet::new(),
        );
        assert!(
            state.position_reconciliation_is_current(gate.command_id, (split_yes_id, account_id))
        );
    }

    // Subsequent begin_report emits nothing
    state.begin_report(UUID4::new()).await;
    assert!(events.try_recv().is_err());

    server.abort();
}

#[rstest::rstest]
#[tokio::test]
async fn test_convert_sub_cent_multi_leg_cost_conservation_and_zero_residual() {
    let account_id = AccountId::from("POLYMARKET-001");
    let nrm_hex = format!("0x{}00", "bb".repeat(31));
    let nrm_bytes = parse_bytes32(&nrm_hex, "neg_risk_market_id").unwrap();

    let make_bo = |cid: &str, token: &str, outcome: &str, idx: u8| {
        let mut bo = binary_option();
        bo.id = InstrumentId::from(format!("{cid}-{token}.POLYMARKET").as_str());
        bo.raw_symbol = Symbol::from(token);
        bo.outcome = Some(Ustr::from(outcome));
        bo.price_precision = 4;
        bo.price_increment = Price::from("0.0100");
        bo.info = Some(Params::new(
            [
                (MARKET_VERSION_KEY.to_string(), json!("v1")),
                ("condition_id".to_string(), json!(cid)),
                (
                    "question_id".to_string(),
                    json!(format!("0x{}{idx:02x}", "bb".repeat(31))),
                ),
            ]
            .into(),
        ));
        InstrumentAny::BinaryOption(bo)
    };

    // Case A: 10-outcome event, burn 1 NO leg at 0.05 -> allocate $0.05 across 9 minted YES legs
    let cids: Vec<String> = (0_u8..10)
        .map(|i| format!("0x{}{i:02x}", "22".repeat(31)))
        .collect();
    let token_instruments = Arc::new(AtomicMap::new());
    let no0 = make_bo(&cids[0], "1000", "No", 0);
    let no0_id = no0.id();
    token_instruments.insert(Ustr::from("1000"), no0);

    for (idx, cid) in cids.iter().enumerate().skip(1) {
        let yes_token = format!("{}", 1000 + idx * 10);
        let no_token = format!("{}", 1000 + idx * 10 + 1);
        token_instruments.insert(
            Ustr::from(&yes_token),
            make_bo(cid, &yes_token, "Yes", idx as u8),
        );
        token_instruments.insert(
            Ustr::from(&no_token),
            make_bo(cid, &no_token, "No", idx as u8),
        );
    }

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

    let state = Arc::new(PositionReconciliation {
        account_id,
        deposit_wallet: Address::ZERO,
        inner: Mutex::new(ReconciliationInner {
            active: true,
            ..ReconciliationInner::default()
        }),
        relayer: Mutex::new(None),
        http_client: None,
        signature_type: PolymarketSignatureType::Poly1271,
        token_instruments: Arc::clone(&token_instruments),
        load_ids: None,
        cached_positions: Mutex::new(AHashMap::from([(
            no0_id,
            CachedPositionSnapshot {
                quantity: dec!(10),
                avg_px_open: Some(dec!(0.05)),
            },
        )])),
        collateral_locks: Arc::clone(&collateral),
        settlement: Arc::clone(&settlement),
        emitter,
    });

    let mut guard = state
        .begin_operation(PositionOperationRequest::Convert(ConvertRequest {
            group: ConvertGroup::V1 {
                neg_risk_market_id: nrm_bytes,
                burned_conditions: AHashSet::from([
                    parse_bytes32(&cids[0], "condition_id").unwrap()
                ]),
            },
            market_version: "v1",
            burned_condition_ids: vec![cids[0].clone()],
            burned_legs: vec![TrackedPositionLeg {
                instrument_id: no0_id,
                token_id: "1000".to_string(),
                asset_type: AssetType::Conditional,
            }],
            amount: dec!(10),
            pusd_credit: Decimal::ZERO,
        }))
        .unwrap();

    guard
        .finish("tx-sub-cent", &RelayerTransactionState::Confirmed, None)
        .await;

    let mut minted_prices = Vec::new();
    let mut burned_prices = Vec::new();

    while let Ok(event) = events.try_recv() {
        if let ExecutionEvent::Report(ExecutionReport::Fill(report)) = event {
            if report.order_side == OrderSide::Buy {
                minted_prices.push(report.last_px.as_decimal());
            } else {
                burned_prices.push(report.last_px.as_decimal());
            }
        }
    }

    assert_eq!(burned_prices, vec![dec!(0.0500)]);
    assert_eq!(minted_prices.len(), 9);
    assert_eq!(
        minted_prices,
        vec![
            dec!(0.0056),
            dec!(0.0056),
            dec!(0.0056),
            dec!(0.0056),
            dec!(0.0056),
            dec!(0.0055),
            dec!(0.0055),
            dec!(0.0055),
            dec!(0.0055),
        ]
    );
    assert_eq!(minted_prices.iter().copied().sum::<Decimal>(), dec!(0.0500));

    // Case B: arbitrage excess pUSD release (2 burned NO legs at 0.45 each, 1.00 pUSD credit/share) -> residual == 0
    let no1_id = InstrumentId::from(format!("{}-1011.POLYMARKET", cids[1]).as_str());
    state.sync_cached_positions(AHashMap::from([
        (
            no0_id,
            CachedPositionSnapshot {
                quantity: dec!(10),
                avg_px_open: Some(dec!(0.45)),
            },
        ),
        (
            no1_id,
            CachedPositionSnapshot {
                quantity: dec!(10),
                avg_px_open: Some(dec!(0.45)),
            },
        ),
    ]));

    let mut arb_guard = state
        .begin_operation(PositionOperationRequest::Convert(ConvertRequest {
            group: ConvertGroup::V1 {
                neg_risk_market_id: nrm_bytes,
                burned_conditions: AHashSet::from([
                    parse_bytes32(&cids[0], "condition_id").unwrap(),
                    parse_bytes32(&cids[1], "condition_id").unwrap(),
                ]),
            },
            market_version: "v1",
            burned_condition_ids: vec![cids[0].clone(), cids[1].clone()],
            burned_legs: vec![
                TrackedPositionLeg {
                    instrument_id: no0_id,
                    token_id: "1000".to_string(),
                    asset_type: AssetType::Conditional,
                },
                TrackedPositionLeg {
                    instrument_id: no1_id,
                    token_id: "1011".to_string(),
                    asset_type: AssetType::Conditional,
                },
            ],
            amount: dec!(10),
            pusd_credit: dec!(10),
        }))
        .unwrap();

    arb_guard
        .finish(
            "tx-zero-residual",
            &RelayerTransactionState::Confirmed,
            None,
        )
        .await;

    let mut zero_minted_prices = Vec::new();

    while let Ok(event) = events.try_recv() {
        if let ExecutionEvent::Report(ExecutionReport::Fill(report)) = event
            && report.order_side == OrderSide::Buy
        {
            zero_minted_prices.push(report.last_px.as_decimal());
        }
    }

    assert_eq!(zero_minted_prices.len(), 8);
    assert!(
        zero_minted_prices.iter().all(|px| *px == Decimal::ZERO),
        "expected all minted fills to be 0.0000, was {zero_minted_prices:?}",
    );
}
