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

//! Integration tests for Deposit Wallet split, merge, and redeem operations.

use std::{
    collections::{HashMap, VecDeque},
    net::SocketAddr,
    sync::{
        Arc, Once,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use log::{Level, LevelFilter, Log, Metadata, Record};
use nautilus_common::testing::wait_until_async;
use nautilus_network::http::HttpClient;
use nautilus_polymarket::{
    common::credential::{EvmPrivateKey, RelayerApiKey},
    http::{
        error::Error,
        relayer::{PolymarketRelayerHttpClient, RelayerWalletSubmit},
    },
    positions::{PolymarketPositionClient, PolymarketPositionOutcome},
    signing::eip712::{
        CONDITIONAL_TOKENS, CTF_COLLATERAL_ADAPTER, DEPOSIT_WALLET_FACTORY, DepositWalletCall,
        EXCHANGE_V3, NEG_RISK_CTF_COLLATERAL_ADAPTER, POLYMARKET_COLLATERAL_TOKEN,
        POSITION_MANAGER, ROUTER,
    },
};
use rstest::rstest;
use rust_decimal_macros::dec;
use serde_json::{Value, json};

use crate::mock_venue::RequestGate;

const TEST_PRIVATE_KEY: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
const TEST_SIGNER: &str = "0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266";
pub(super) const TEST_DEPOSIT_WALLET: &str = "0x1111111111111111111111111111111111111111";
pub(super) const CONDITION_ID: &str =
    "0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const CONDITION_ID_2: &str = "0xdddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";

#[derive(Clone)]
struct TestServerState {
    wallet: Arc<tokio::sync::Mutex<String>>,
    owner: Arc<tokio::sync::Mutex<String>>,
    market: Arc<tokio::sync::Mutex<Value>>,
    markets_by_condition: Arc<tokio::sync::Mutex<HashMap<String, Value>>>,
    market_responses: Arc<tokio::sync::Mutex<VecDeque<(Value, Duration)>>>,
    market_status: Arc<tokio::sync::Mutex<StatusCode>>,
    nonce: Arc<tokio::sync::Mutex<Value>>,
    submit_status: Arc<tokio::sync::Mutex<StatusCode>>,
    submit_body: Arc<tokio::sync::Mutex<Value>>,
    submit_delay: Arc<tokio::sync::Mutex<Duration>>,
    submit_count: Arc<AtomicUsize>,
    submit_gate: Arc<RequestGate>,
    poll_gate: Arc<RequestGate>,
    rpc_code: Arc<tokio::sync::Mutex<String>>,
    rpc_code_gate: Arc<RequestGate>,
    rpc_error: Arc<tokio::sync::Mutex<bool>>,
    rpc_identity: Arc<tokio::sync::Mutex<Option<Value>>>,
    legacy_wallet: Arc<tokio::sync::Mutex<Option<String>>>,
    submit_empty_body: Arc<tokio::sync::Mutex<bool>>,
    last_submit: Arc<tokio::sync::Mutex<Option<Value>>>,
    last_headers: Arc<tokio::sync::Mutex<HashMap<String, String>>>,
    poll_pages: Arc<tokio::sync::Mutex<VecDeque<Value>>>,
    poll_statuses: Arc<tokio::sync::Mutex<VecDeque<StatusCode>>>,
    split_poll_observations: Option<SplitPollObservations>,
    market_requests: Arc<tokio::sync::Mutex<Vec<String>>>,
    rpc_reads: Arc<tokio::sync::Mutex<Vec<Value>>>,
    collateral_balance: Arc<tokio::sync::Mutex<u64>>,
    router_allowance: Arc<tokio::sync::Mutex<u64>>,
    router_operator: Arc<tokio::sync::Mutex<bool>>,
    allowance_overrides: Arc<tokio::sync::Mutex<HashMap<alloy_primitives::Address, u64>>>,
    operator_overrides: Arc<tokio::sync::Mutex<HashMap<alloy_primitives::Address, bool>>>,
    position_balances: Arc<tokio::sync::Mutex<[u64; 2]>>,
    ctf_position_balances: Arc<tokio::sync::Mutex<HashMap<alloy_primitives::U256, u64>>>,
    ctf_default_position_balance: Arc<tokio::sync::Mutex<u64>>,
    finalized_timestamp: Arc<tokio::sync::Mutex<u64>>,
    finalized_nonce: Arc<tokio::sync::Mutex<Option<u64>>>,
    payout: Arc<tokio::sync::Mutex<Option<u64>>>,
}

impl Default for TestServerState {
    fn default() -> Self {
        Self {
            wallet: Arc::new(tokio::sync::Mutex::new(TEST_DEPOSIT_WALLET.into())),
            owner: Arc::new(tokio::sync::Mutex::new(TEST_SIGNER.into())),
            market: Arc::new(tokio::sync::Mutex::new(market_json(false))),
            markets_by_condition: Arc::default(),
            market_responses: Arc::default(),
            market_status: Arc::new(tokio::sync::Mutex::new(StatusCode::OK)),
            nonce: Arc::new(tokio::sync::Mutex::new(
                json!({"address": TEST_SIGNER, "nonce": "7"}),
            )),
            submit_status: Arc::new(tokio::sync::Mutex::new(StatusCode::OK)),
            submit_body: Arc::new(tokio::sync::Mutex::new(json!({
                "transactionID": "tx-1",
                "state": "STATE_NEW"
            }))),
            submit_delay: Arc::new(tokio::sync::Mutex::new(Duration::ZERO)),
            submit_count: Arc::new(AtomicUsize::new(0)),
            submit_gate: Arc::default(),
            poll_gate: Arc::default(),
            rpc_code: Arc::new(tokio::sync::Mutex::new("0x1234".into())),
            rpc_code_gate: Arc::default(),
            rpc_error: Arc::new(tokio::sync::Mutex::new(false)),
            rpc_identity: Arc::new(tokio::sync::Mutex::new(None)),
            legacy_wallet: Arc::new(tokio::sync::Mutex::new(None)),
            submit_empty_body: Arc::new(tokio::sync::Mutex::new(false)),
            last_submit: Arc::new(tokio::sync::Mutex::new(None)),
            last_headers: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            poll_pages: Arc::new(tokio::sync::Mutex::new(VecDeque::from([json!({
                "transaction_id": "tx-1",
                "transaction_hash": "0xabc",
                "state": "STATE_CONFIRMED",
                "error_msg": null
            })]))),
            poll_statuses: Arc::new(tokio::sync::Mutex::new(VecDeque::new())),
            split_poll_observations: None,
            market_requests: Arc::new(tokio::sync::Mutex::new(Vec::new())),
            rpc_reads: Arc::new(tokio::sync::Mutex::new(Vec::new())),
            collateral_balance: Arc::new(tokio::sync::Mutex::new(4_000_001)),
            router_allowance: Arc::new(tokio::sync::Mutex::new(3_000_002)),
            router_operator: Arc::new(tokio::sync::Mutex::new(true)),
            allowance_overrides: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            operator_overrides: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            position_balances: Arc::new(tokio::sync::Mutex::new([2_000_003, 1_000_004])),
            ctf_position_balances: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            ctf_default_position_balance: Arc::new(tokio::sync::Mutex::new(3_000_003)),
            finalized_timestamp: Arc::new(tokio::sync::Mutex::new(0)),
            finalized_nonce: Arc::new(tokio::sync::Mutex::new(None)),
            payout: Arc::new(tokio::sync::Mutex::new(Some(750_005))),
        }
    }
}

fn market_json(neg_risk: bool) -> Value {
    json!({
        "version": "v1",
        "condition_id": CONDITION_ID,
        "closed": false,
        "neg_risk": neg_risk,
        "tokens": [
            {"token_id": "1", "outcome": "Yes", "winner": false},
            {"token_id": "2", "outcome": "No", "winner": false}
        ]
    })
}

async fn handle_health() -> &'static str {
    "ok"
}

async fn handle_market(
    State(state): State<TestServerState>,
    Path(condition_id): Path<String>,
) -> Response {
    state
        .market_requests
        .lock()
        .await
        .push(condition_id.clone());
    let status = *state.market_status.lock().await;
    let mapped = state
        .markets_by_condition
        .lock()
        .await
        .get(&condition_id)
        .cloned();
    let market = if mapped.is_none() {
        state.market_responses.lock().await.pop_front()
    } else {
        None
    };
    let body = if let Some(body) = mapped {
        body
    } else if let Some((body, delay)) = market {
        tokio::time::sleep(delay).await;
        body
    } else {
        state.market.lock().await.clone()
    };
    (status, Json(body)).into_response()
}

async fn handle_nonce(State(state): State<TestServerState>) -> Json<Value> {
    Json(state.nonce.lock().await.clone())
}

async fn handle_submit(
    State(state): State<TestServerState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mut captured = HashMap::new();

    for (name, value) in &headers {
        if let Ok(value) = value.to_str() {
            captured.insert(name.as_str().to_string(), value.to_string());
        }
    }

    *state.last_headers.lock().await = captured;
    if let Ok(value) = serde_json::from_slice::<Value>(&body) {
        *state.last_submit.lock().await = Some(value);
    }

    state.submit_count.fetch_add(1, Ordering::SeqCst);
    state.submit_gate.wait().await;
    let delay = *state.submit_delay.lock().await;
    if delay > Duration::ZERO {
        tokio::time::sleep(delay).await;
    }

    let status = *state.submit_status.lock().await;
    if *state.submit_empty_body.lock().await {
        return status.into_response();
    }

    let body = state.submit_body.lock().await.clone();
    (status, Json(body)).into_response()
}

async fn handle_transaction(
    State(state): State<TestServerState>,
    Path(id): Path<String>,
) -> Response {
    if let Some(observations) = &state.split_poll_observations {
        observations
            .calls
            .lock()
            .await
            .push((observations.position_reads.load(Ordering::Acquire), id));
    }
    state.poll_gate.wait().await;

    let status = state
        .poll_statuses
        .lock()
        .await
        .pop_front()
        .unwrap_or(StatusCode::OK);
    let mut pages = state.poll_pages.lock().await;
    let body = pages
        .pop_front()
        .unwrap_or_else(|| json!({"transaction_id": "tx-1", "state": "STATE_NEW"}));
    (status, Json(body)).into_response()
}

async fn start_mock_server(state: TestServerState) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    *state.wallet.lock().await = wallet_address(&addr);
    let router = Router::new()
        .route("/", post(handle_rpc))
        .route("/health", get(handle_health))
        .route("/markets/{condition_id}", get(handle_market))
        .route("/v1/account/transactions/params", get(handle_nonce))
        .route("/submit", post(handle_submit))
        .route("/v1/account/transactions/{id}", get(handle_transaction))
        .with_state(state);

    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    wait_until_async(
        || async move {
            HttpClient::builder()
                .build()
                .unwrap()
                .get(format!("http://{addr}/health"), None, None, Some(1), None)
                .await
                .is_ok()
        },
        Duration::from_secs(5),
    )
    .await;

    addr
}

fn position_client(addr: &SocketAddr) -> PolymarketPositionClient {
    position_client_with_timeout(addr, 2)
}

fn position_client_with_timeout(addr: &SocketAddr, timeout_secs: u64) -> PolymarketPositionClient {
    let base_url = Some(format!("http://{addr}"));
    PolymarketPositionClient::new(
        &EvmPrivateKey::new(TEST_PRIVATE_KEY).unwrap(),
        &wallet_address(addr),
        RelayerApiKey::new("relayer-key".into(), TEST_SIGNER).unwrap(),
        base_url.clone(),
        base_url,
        Some(timeout_secs),
        None,
    )
    .unwrap()
    .with_rpc_url(format!("http://{addr}/"))
    .with_deadline_secs(60)
    .with_wait_timeout(Duration::from_millis(400))
    .with_poll_interval(Duration::from_millis(10))
}

#[derive(Clone)]
pub(super) struct SplitPollObservations {
    pub position_reads: Arc<AtomicUsize>,
    pub calls: Arc<tokio::sync::Mutex<Vec<(usize, String)>>>,
}

pub(super) struct SplitTestClient {
    pub client: PolymarketPositionClient,
    pub wallet: String,
    pub submit_count: Arc<AtomicUsize>,
    pub submit_gate: Arc<RequestGate>,
    pub rpc_code_gate: Arc<RequestGate>,
    #[cfg(feature = "test-cache-persistence")]
    pub poll_gate: Arc<RequestGate>,
    pub nonce: Arc<tokio::sync::Mutex<Value>>,
    pub poll_pages: Arc<tokio::sync::Mutex<VecDeque<Value>>>,
    pub poll_statuses: Arc<tokio::sync::Mutex<VecDeque<StatusCode>>>,
    pub rpc_reads: Arc<tokio::sync::Mutex<Vec<Value>>>,
}

pub(super) async fn split_test_client(
    condition_id: &str,
    tokens: [&str; 2],
    version: &str,
    submit: Value,
    observations: Option<SplitPollObservations>,
) -> SplitTestClient {
    let state = TestServerState {
        split_poll_observations: observations,
        ..Default::default()
    };
    let mut market = market_json(false);
    market["condition_id"] = json!(condition_id);
    market["version"] = json!(version);
    market["tokens"] = json!([
        {"token_id": tokens[0], "outcome": "Yes", "winner": false},
        {"token_id": tokens[1], "outcome": "No", "winner": false},
    ]);
    *state.market.lock().await = market;
    *state.submit_body.lock().await = submit;
    *state.collateral_balance.lock().await = 40_000_000;
    *state.router_allowance.lock().await = 40_000_000;
    let address = start_mock_server(state.clone()).await;
    SplitTestClient {
        client: position_client_with_timeout(&address, 8),
        wallet: wallet_address(&address),
        submit_count: state.submit_count,
        submit_gate: state.submit_gate,
        rpc_code_gate: state.rpc_code_gate,
        #[cfg(feature = "test-cache-persistence")]
        poll_gate: state.poll_gate,
        nonce: state.nonce,
        poll_pages: state.poll_pages,
        poll_statuses: state.poll_statuses,
        rpc_reads: state.rpc_reads,
    }
}

pub(super) async fn convert_test_client(
    markets: HashMap<String, Value>,
    submit: Value,
    no_balance_base_units: u64,
) -> SplitTestClient {
    let state = TestServerState::default();
    *state.markets_by_condition.lock().await = markets;
    *state.submit_body.lock().await = submit;
    *state.position_balances.lock().await = [no_balance_base_units, no_balance_base_units];
    *state.ctf_default_position_balance.lock().await = no_balance_base_units;
    let address = start_mock_server(state.clone()).await;
    SplitTestClient {
        client: position_client_with_timeout(&address, 8),
        wallet: wallet_address(&address),
        submit_count: state.submit_count,
        submit_gate: state.submit_gate,
        rpc_code_gate: state.rpc_code_gate,
        #[cfg(feature = "test-cache-persistence")]
        poll_gate: state.poll_gate,
        nonce: state.nonce,
        poll_pages: state.poll_pages,
        poll_statuses: state.poll_statuses,
        rpc_reads: state.rpc_reads,
    }
}

#[rstest]
#[case(None)]
#[case(Some("unknown"))]
#[tokio::test]
async fn test_position_operations_refuse_unsupported_protocol(
    #[case] version: Option<&str>,
    #[values("split", "merge", "redeem")] operation: &str,
) {
    let state = TestServerState::default();
    let mut market = market_json(true);
    if let Some(version) = version {
        market["version"] = json!(version);
    } else {
        market.as_object_mut().unwrap().remove("version");
    }

    *state.market.lock().await = market;
    let addr = start_mock_server(state.clone()).await;
    let client = position_client(&addr);
    let result = match operation {
        "split" => client.split_position(CONDITION_ID, dec!(1)).await,
        "merge" => client.merge_positions(CONDITION_ID, dec!(1)).await,
        "redeem" => client.redeem_positions(CONDITION_ID).await,
        _ => unreachable!(),
    };

    let error = result.unwrap_err();
    assert!(error.to_string().contains("Unsupported Polymarket"));
    assert!(error.to_string().contains(version.unwrap_or("missing")));
    assert_eq!(state.submit_count.load(Ordering::Acquire), 0);
    assert_eq!(*state.last_submit.lock().await, None);
}

#[rstest]
#[tokio::test]
async fn test_split_position_confirms_and_targets_standard_adapter() {
    let state = TestServerState::default();
    let addr = start_mock_server(state.clone()).await;
    let client = position_client(&addr);

    let tx = client.split_position(CONDITION_ID, dec!(1)).await.unwrap();
    assert_eq!(tx.transaction_id(), "tx-1");
    let outcome = tx.wait().await.unwrap();
    assert_eq!(
        outcome,
        PolymarketPositionOutcome::Confirmed {
            transaction_id: "tx-1".into(),
            transaction_hash: Some("0xabc".into()),
        }
    );

    let submit = state.last_submit.lock().await.clone().unwrap();
    assert_eq!(submit["type"], "WALLET");
    assert_eq!(submit["from"], TEST_SIGNER);
    assert_eq!(submit["to"], format!("{DEPOSIT_WALLET_FACTORY:#x}"));
    assert_eq!(submit["metadata"], "Split position");
    assert_eq!(
        submit["depositWalletParams"]["depositWallet"],
        wallet_address(&addr)
    );
    assert_eq!(
        submit["depositWalletParams"]["calls"][0]["target"],
        format!("{CTF_COLLATERAL_ADAPTER:#x}")
    );
    assert_eq!(submit["depositWalletParams"]["calls"][0]["value"], "0");
    let headers = state.last_headers.lock().await.clone();
    assert_eq!(
        headers.get("relayer_api_key").map(String::as_str),
        Some("relayer-key")
    );
    assert_eq!(
        headers.get("relayer_api_key_address").map(String::as_str),
        Some(TEST_SIGNER)
    );
}

#[rstest]
#[tokio::test]
async fn test_merge_positions_targets_neg_risk_adapter() {
    let state = TestServerState::default();
    *state.market.lock().await = market_json(true);
    let addr = start_mock_server(state.clone()).await;
    let client = position_client(&addr);

    client
        .merge_positions(CONDITION_ID, dec!(0.5))
        .await
        .unwrap();

    let submit = state.last_submit.lock().await.clone().unwrap();
    assert_eq!(
        submit["depositWalletParams"]["calls"][0]["target"],
        format!("{NEG_RISK_CTF_COLLATERAL_ADAPTER:#x}")
    );
}

#[rstest]
#[tokio::test]
async fn test_redeem_positions_confirms() {
    let state = TestServerState::default();
    let addr = start_mock_server(state).await;
    let client = position_client(&addr);

    let outcome = client
        .redeem_positions(CONDITION_ID)
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        PolymarketPositionOutcome::Confirmed { .. }
    ));
}

#[rstest]
#[tokio::test]
async fn test_redeem_positions_batch_preserves_calls(#[values(1, 4, 51)] count: usize) {
    let state = TestServerState::default();
    let conditions = (0..count)
        .map(|i| format!("0x{:064x}", i % 3))
        .collect::<Vec<_>>();

    for (i, condition) in conditions.iter().enumerate() {
        let mut market = market_json(i % 3 == 1);
        market["condition_id"] = json!(condition);
        state
            .market_responses
            .lock()
            .await
            .push_back((market, Duration::ZERO));
    }
    let condition_ids = conditions.iter().map(String::as_str).collect::<Vec<_>>();
    let addr = start_mock_server(state.clone()).await;
    position_client(&addr)
        .redeem_positions_batch(&condition_ids)
        .await
        .unwrap();
    let submit = state.last_submit.lock().await.clone().unwrap();
    assert_eq!(submit["type"], "WALLET");
    assert_eq!(submit["metadata"], "Redeem positions batch");
    let calls = submit["depositWalletParams"]["calls"].as_array().unwrap();
    assert_eq!(calls.len(), count);
    for (i, (call, condition)) in calls.iter().zip(&conditions).enumerate() {
        let expected = nautilus_polymarket::positions::calldata::encode_redeem_positions(
            condition,
            i % 3 == 1,
        )
        .unwrap();
        assert_eq!(
            call,
            &json!({"target": format!("{:#x}", expected.target), "value": "0", "data": expected.data.to_string()})
        );
    }
    assert_eq!(state.submit_count.load(Ordering::SeqCst), 1);
}

#[rstest]
#[tokio::test]
async fn test_batch_preparation_submits_nothing(
    #[values("empty", "v2", "id", "neg_risk", "serde", "timeout", "cancelled")] failure: &str,
) {
    install_log_capture();
    let state = TestServerState::default();
    let mut market = if failure == "v2" {
        market_v2_json(1)
    } else {
        market_json(false)
    };

    if failure != "v2" {
        market["condition_id"] = json!(CONDITION_ID_2);
    }
    let condition = market["condition_id"].as_str().unwrap().to_string();
    match failure {
        "id" => market["condition_id"] = json!(CONDITION_ID),
        "neg_risk" => {
            market.as_object_mut().unwrap().remove("neg_risk");
        }
        "serde" => market["tokens"] = json!(0),
        _ => {}
    }
    let delay = if matches!(failure, "timeout" | "cancelled") {
        Duration::from_secs(3)
    } else {
        Duration::ZERO
    };
    state.market_responses.lock().await.extend([
        (market_json(false), Duration::ZERO),
        (market.clone(), delay),
    ]);
    let addr = start_mock_server(state.clone()).await;
    let empty = failure == "empty";
    let conditions = if empty {
        vec![]
    } else {
        vec![CONDITION_ID, &condition]
    };
    let client = position_client(&addr);
    let preparation = client.redeem_positions_batch(&conditions);

    let error = if failure == "cancelled" {
        tokio::select! {
            _ = preparation => panic!("Preparation completed before cancellation"),
            () = wait_until_async(
                || async { state.market_requests.lock().await.len() == 2 },
                Duration::from_secs(2),
            ) => {}
        }
        None
    } else {
        Some(preparation.await.unwrap_err())
    };
    assert_eq!(
        state.market_requests.lock().await.len(),
        if empty { 0 } else { 2 }
    );
    assert!(state.rpc_reads.lock().await.is_empty());
    assert_eq!(state.submit_count.load(Ordering::SeqCst), 0);

    if let Some(e) = error {
        match failure {
            "empty" => assert!(
                matches!(&e, Error::BadRequest(message) if message == "redeem_positions_batch requires at least one condition")
            ),
            "timeout" => {
                assert!(matches!(e, Error::Timeout));
                assert!(e.is_retryable());
            }
            _ => {
                match failure {
                    "serde" => assert!(matches!(e, Error::Serde(_))),
                    _ => assert!(matches!(e, Error::BadRequest(_))),
                }
                state
                    .market_responses
                    .lock()
                    .await
                    .push_back((market, Duration::ZERO));
                let single = client.redeem_positions(&condition).await.unwrap_err();
                assert_eq!(std::mem::discriminant(&e), std::mem::discriminant(&single));
                assert_eq!(e.to_string(), single.to_string());
            }
        }
    }
    position_client(&addr)
        .redeem_positions(CONDITION_ID)
        .await
        .unwrap();
    let wallet = wallet_address(&addr);
    let records = RECOVERY_LOG_CAPTURE
        .records
        .lock()
        .iter()
        .filter(|(level, message)| *level == Level::Warn && message.contains(&wallet))
        .cloned()
        .collect::<Vec<_>>();

    if matches!(failure, "empty" | "cancelled") {
        assert!(records.is_empty());
    } else {
        assert_eq!(records.len(), 1);
        assert!(records[0].1.contains(&format!(
            "condition_index=1, condition_id={condition}, error="
        )));
    }
}

#[rstest]
#[tokio::test]
async fn test_missing_neg_risk_is_invalid_metadata() {
    let state = TestServerState::default();
    *state.market.lock().await = json!({
        "version": "v1",
        "condition_id": CONDITION_ID,
        "closed": false,
        "tokens": []
    });
    let addr = start_mock_server(state).await;
    let client = position_client(&addr);

    let err = client
        .split_position(CONDITION_ID, dec!(1))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("missing neg_risk"));
}

#[rstest]
#[tokio::test]
async fn test_submit_rejection_is_explicit(#[values(false, true)] v2: bool) {
    let state = TestServerState {
        market: Arc::new(tokio::sync::Mutex::new(if v2 {
            market_v2_json(1)
        } else {
            market_json(false)
        })),
        ..TestServerState::default()
    };

    let condition = state.market.lock().await["condition_id"]
        .as_str()
        .unwrap()
        .to_string();
    *state.submit_status.lock().await = StatusCode::BAD_REQUEST;
    *state.submit_body.lock().await = json!({"error": "invalid signature"});
    let addr = start_mock_server(state).await;
    let client = position_client(&addr);

    let err = client
        .split_position(&condition, dec!(1))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("400"));
    assert!(err.to_string().contains("invalid signature"));
}

#[rstest]
#[tokio::test]
async fn test_submit_empty_body_is_ambiguous() {
    let state = TestServerState::default();
    *state.submit_empty_body.lock().await = true;
    let addr = start_mock_server(state).await;
    let client = position_client(&addr);

    let err = client
        .split_position(CONDITION_ID, dec!(1))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("transaction outcome is unknown"));
}

#[rstest]
#[tokio::test]
async fn test_submit_timeout_is_ambiguous() {
    let state = TestServerState::default();
    *state.submit_delay.lock().await = Duration::from_millis(1500);
    let addr = start_mock_server(state).await;
    let base_url = Some(format!("http://{addr}"));
    let client = PolymarketPositionClient::new(
        &EvmPrivateKey::new(TEST_PRIVATE_KEY).unwrap(),
        &wallet_address(&addr),
        RelayerApiKey::new("relayer-key".into(), TEST_SIGNER).unwrap(),
        base_url.clone(),
        base_url,
        Some(1),
        None,
    )
    .unwrap()
    .with_rpc_url(format!("http://{addr}/"));

    let err = client
        .split_position(CONDITION_ID, dec!(1))
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "timeout");
}

#[rstest]
#[tokio::test]
async fn test_wait_retries_transient_poll_error() {
    let state = TestServerState::default();
    *state.poll_statuses.lock().await =
        VecDeque::from([StatusCode::INTERNAL_SERVER_ERROR, StatusCode::OK]);
    *state.poll_pages.lock().await = VecDeque::from([
        json!({"error": "temporary"}),
        json!({
            "transaction_id": "tx-1",
            "transaction_hash": "0xabc",
            "state": "STATE_CONFIRMED",
            "error_msg": null
        }),
    ]);
    let addr = start_mock_server(state).await;
    let outcome = position_client(&addr)
        .split_position(CONDITION_ID, dec!(1))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        outcome,
        PolymarketPositionOutcome::Confirmed {
            transaction_id: "tx-1".into(),
            transaction_hash: Some("0xabc".into()),
        }
    );
}

#[rstest]
#[tokio::test]
async fn test_submit_omitted_transaction_id_is_ambiguous() {
    let state = TestServerState::default();
    *state.submit_body.lock().await = json!({"state": "STATE_NEW"});
    let addr = start_mock_server(state).await;
    let client = position_client(&addr);

    let err = client
        .split_position(CONDITION_ID, dec!(1))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("transaction outcome is unknown"));
}

#[rstest]
#[tokio::test]
async fn test_wait_failed_and_invalid_terminal_states() {
    let failed_state = TestServerState::default();
    *failed_state.poll_pages.lock().await = VecDeque::from([json!({
        "transaction_id": "tx-1",
        "state": "STATE_FAILED",
        "error_msg": "reverted"
    })]);
    let addr = start_mock_server(failed_state).await;
    let failed = position_client(&addr)
        .split_position(CONDITION_ID, dec!(1))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        failed,
        PolymarketPositionOutcome::Failed {
            transaction_id: "tx-1".into(),
            transaction_hash: None,
            error_msg: Some("reverted".into()),
        }
    );

    let invalid_state = TestServerState::default();
    *invalid_state.poll_pages.lock().await = VecDeque::from([json!({
        "transaction_id": "tx-1",
        "state": "STATE_INVALID",
        "error_msg": "bad nonce"
    })]);
    let addr = start_mock_server(invalid_state).await;
    let invalid = position_client(&addr)
        .split_position(CONDITION_ID, dec!(1))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        invalid,
        PolymarketPositionOutcome::Invalid {
            transaction_id: "tx-1".into(),
            error_msg: Some("bad nonce".into()),
        }
    );
}

#[rstest]
#[tokio::test]
async fn test_wait_timeout_leaves_outcome_unknown() {
    let state = TestServerState::default();
    *state.poll_pages.lock().await = VecDeque::new();
    let addr = start_mock_server(state).await;
    let client = position_client(&addr).with_wait_timeout(Duration::from_millis(50));

    let err = client
        .split_position(CONDITION_ID, dec!(1))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("wait timed out"));
    assert!(err.to_string().contains("tx-1"));
}

#[rstest]
fn test_client_requires_distinct_deposit_wallet() {
    let err = PolymarketPositionClient::new(
        &EvmPrivateKey::new(TEST_PRIVATE_KEY).unwrap(),
        TEST_SIGNER,
        RelayerApiKey::new("relayer-key".into(), TEST_SIGNER).unwrap(),
        None,
        None,
        Some(2),
        None,
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("funder distinct from the signing address")
    );
}

#[rstest]
#[case(Some("unrelated-tx"))]
#[case(None)]
#[tokio::test]
async fn test_wait_rejects_mismatched_transaction_id(#[case] transaction_id: Option<&str>) {
    let state = TestServerState::default();
    *state.poll_pages.lock().await = VecDeque::from([json!({
        "transaction_id": transaction_id,
        "state": "STATE_CONFIRMED"
    })]);
    let addr = start_mock_server(state).await;
    let tx = position_client(&addr)
        .split_position(CONDITION_ID, dec!(1))
        .await
        .unwrap();
    let err = tx.wait().await.unwrap_err();
    assert!(err.to_string().contains("did not match transaction tx-1"));
}

#[rstest]
#[tokio::test]
async fn test_relayer_preserves_signature_on_wire() {
    let state = TestServerState::default();
    let addr = start_mock_server(state.clone()).await;
    let client = PolymarketRelayerHttpClient::new(
        RelayerApiKey::new("relayer-key".into(), TEST_SIGNER).unwrap(),
        Some(format!("http://{addr}")),
        2,
    )
    .unwrap();

    let call = DepositWalletCall {
        target: CTF_COLLATERAL_ADAPTER,
        value: alloy_primitives::U256::ZERO,
        data: alloy_primitives::Bytes::from_static(&[0xab, 0xcd]),
    };

    let signature = "synthetic-signature-sentinel";

    client
        .submit_wallet_batch(RelayerWalletSubmit {
            signer: TEST_SIGNER.parse().unwrap(),
            deposit_wallet: TEST_DEPOSIT_WALLET.parse().unwrap(),
            nonce: alloy_primitives::U256::from(7),
            deadline: alloy_primitives::U256::from(11),
            signature,
            metadata: "signature transport test",
            calls: &[call],
        })
        .await
        .unwrap();

    let submit = state.last_submit.lock().await;
    assert_eq!(submit.as_ref().unwrap()["signature"], signature);
}

#[rstest]
#[tokio::test]
async fn test_relayer_rejects_cross_origin_redirect() {
    let sink_state = TestServerState::default();
    let sink = start_mock_server(sink_state.clone()).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let router = Router::new().route(
        "/submit",
        post(move || async move {
            (
                StatusCode::TEMPORARY_REDIRECT,
                [("location", format!("http://{sink}/submit"))],
            )
        }),
    );

    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = PolymarketRelayerHttpClient::new(
        RelayerApiKey::new("dummy-redirect-key".into(), TEST_SIGNER).unwrap(),
        Some(format!("http://{addr}")),
        2,
    )
    .unwrap();

    let call = nautilus_polymarket::signing::eip712::DepositWalletCall {
        target: CTF_COLLATERAL_ADAPTER,
        value: alloy_primitives::U256::ZERO,
        data: alloy_primitives::Bytes::new(),
    };

    let err = client
        .submit_wallet_batch(RelayerWalletSubmit {
            signer: TEST_SIGNER.parse().unwrap(),
            deposit_wallet: TEST_DEPOSIT_WALLET.parse().unwrap(),
            nonce: alloy_primitives::U256::ZERO,
            deadline: alloy_primitives::U256::ZERO,
            signature: "dummy-signature",
            metadata: "redirect test",
            calls: &[call],
        })
        .await
        .unwrap_err();

    assert!(err.to_string().contains("307"));
    assert_eq!(*sink_state.last_submit.lock().await, None);
    assert_eq!(*sink_state.last_headers.lock().await, HashMap::new());
}

fn wallet_address(addr: &SocketAddr) -> String {
    format!("0x{:040x}", addr.port())
}

#[rstest]
#[case("split", "cancelled")]
#[case("merge", "omitted_id")]
#[case("redeem", "rejected")]
#[case("split", "timeout")]
#[case("merge", "accepted")]
#[case("batch", "cancelled")]
#[tokio::test]
async fn test_recovery_record_precedes_submit_response(
    #[case] operation: &'static str,
    #[case] response: &str,
) {
    install_log_capture();

    let state = TestServerState::default();

    if operation == "batch" {
        let mut market = market_json(true);
        market["condition_id"] = json!(CONDITION_ID_2);
        state.market_responses.lock().await.extend([
            (market_json(false), Duration::ZERO),
            (market, Duration::ZERO),
        ]);
    }
    *state.submit_delay.lock().await = if matches!(response, "cancelled" | "timeout") {
        Duration::from_secs(3)
    } else {
        Duration::from_millis(200)
    };

    if response == "omitted_id" {
        *state.submit_body.lock().await = json!({"state": "STATE_NEW"});
    } else if response == "rejected" {
        *state.submit_status.lock().await = StatusCode::BAD_REQUEST;
    }

    let addr = start_mock_server(state.clone()).await;

    let task = tokio::spawn(async move {
        let client = position_client(&addr);

        match operation {
            "split" => client.split_position(CONDITION_ID, dec!(1.234567)).await,
            "merge" => client.merge_positions(CONDITION_ID, dec!(2.345678)).await,
            "redeem" => client.redeem_positions(CONDITION_ID).await,
            "batch" => {
                client
                    .redeem_positions_batch(&[CONDITION_ID, CONDITION_ID_2])
                    .await
            }
            _ => unreachable!(),
        }
    });

    wait_until_async(
        || async { state.submit_count.load(Ordering::SeqCst) == 1 },
        Duration::from_secs(2),
    )
    .await;
    let prefix = format!(
        "Deposit Wallet submission: wallet={},",
        wallet_address(&addr)
    );
    let records: Vec<_> = RECOVERY_LOG_CAPTURE
        .records
        .lock()
        .iter()
        .filter(|(_, message)| message.starts_with(&prefix))
        .cloned()
        .collect();
    let body = state.last_submit.lock().await.clone().unwrap();

    if response == "cancelled" {
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    } else {
        let result = task.await.unwrap();

        match response {
            "timeout" => assert!(matches!(result, Err(Error::Timeout))),
            "rejected" => assert!(matches!(result, Err(Error::Http { status: 400, .. }))),
            "omitted_id" => assert_eq!(
                result.unwrap_err().to_string(),
                "decode error: Relayer submit response omitted transaction_id; transaction outcome is unknown",
            ),
            "accepted" => assert_eq!(result.unwrap().transaction_id(), "tx-1"),
            _ => unreachable!(),
        }
    }

    let params = &body["depositWalletParams"];
    let calls = params["calls"].as_array().unwrap();
    assert_eq!(records.len(), calls.len());
    for (call, record) in calls.iter().zip(records) {
        let expected = format!(
            "{prefix} nonce=7, deadline={}, operation={}, target={}, value=0, data={}",
            params["deadline"].as_str().unwrap(),
            body["metadata"].as_str().unwrap(),
            call["target"].as_str().unwrap(),
            call["data"].as_str().unwrap(),
        );
        assert_eq!(record, (Level::Info, expected));
    }
    assert_eq!(body["nonce"], "7");
    assert_eq!(state.submit_count.load(Ordering::SeqCst), 1);
}

fn install_log_capture() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        log::set_logger(&RECOVERY_LOG_CAPTURE).unwrap();
        log::set_max_level(LevelFilter::Info);
    });
}

struct RecoveryLogCapture {
    records: parking_lot::Mutex<Vec<(Level, String)>>,
}

impl Log for RecoveryLogCapture {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.level() <= Level::Info && metadata.target() == "nautilus_polymarket::positions"
    }

    fn log(&self, record: &Record<'_>) {
        if self.enabled(record.metadata()) {
            self.records
                .lock()
                .push((record.level(), record.args().to_string()));
        }
    }

    fn flush(&self) {}
}

static RECOVERY_LOG_CAPTURE: RecoveryLogCapture = RecoveryLogCapture {
    records: parking_lot::Mutex::new(Vec::new()),
};

async fn handle_rpc(State(state): State<TestServerState>, Json(body): Json<Value>) -> Json<Value> {
    state.rpc_reads.lock().await.push(body.clone());
    if *state.rpc_error.lock().await {
        return Json(
            json!({"jsonrpc": "2.0", "id": 1, "error": {"code": -32000, "message": "unavailable"}}),
        );
    }

    let result = if body["method"] == "eth_getCode" {
        state.rpc_code_gate.wait().await;
        state.rpc_code.lock().await.clone()
    } else if body["method"] == "eth_getBlockByNumber" && body["params"][0] == "finalized" {
        let timestamp = *state.finalized_timestamp.lock().await;
        return Json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": {"timestamp": format!("0x{timestamp:x}")}
        }));
    } else if body["method"] == "eth_call" && body["params"][1] == "finalized" {
        let data = body["params"][0]["data"].as_str().unwrap();
        let nonce_selector = alloy_primitives::keccak256(b"nonce()");

        if data.starts_with(&format!(
            "0x{}",
            alloy_primitives::hex::encode(&nonce_selector[..4])
        )) {
            let nonce = match *state.finalized_nonce.lock().await {
                Some(override_nonce) => alloy_primitives::U256::from(override_nonce),
                None => state.nonce.lock().await["nonce"]
                    .as_str()
                    .unwrap()
                    .parse()
                    .unwrap(),
            };
            return Json(json!({"jsonrpc": "2.0", "id": 1, "result": format!("0x{nonce:064x}")}));
        }

        return Json(
            json!({"jsonrpc": "2.0", "id": 1, "error": {"code": -32601, "message": "unsupported finalized call"}}),
        );
    } else if body["method"] != "eth_call" || body["params"][1] != "latest" {
        return Json(
            json!({"jsonrpc": "2.0", "id": 1, "error": {"code": -32601, "message": "unsupported method or block"}}),
        );
    } else {
        let to = body["params"][0]["to"].as_str().unwrap();
        let data = body["params"][0]["data"].as_str().unwrap();
        if let Some(response) = position_rpc_response(&state, to, data).await {
            return Json(response);
        }

        let id_selector = alloy_primitives::keccak256(b"id()");

        if data == format!("0x{}", alloy_primitives::hex::encode(&id_selector[..4]))
            && let Some(response) = state.rpc_identity.lock().await.clone()
        {
            return Json(response);
        }

        let nonce_selector = alloy_primitives::keccak256(b"nonce()");

        if data.starts_with(&format!(
            "0x{}",
            alloy_primitives::hex::encode(&nonce_selector[..4])
        )) {
            let nonce: alloy_primitives::U256 = state.nonce.lock().await["nonce"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap();
            return Json(json!({"jsonrpc": "2.0", "id": 1, "result": format!("0x{nonce:064x}")}));
        }

        let owner_selector = alloy_primitives::keccak256(b"owner()");

        if data.starts_with(&format!(
            "0x{}",
            alloy_primitives::hex::encode(&owner_selector[..4])
        )) {
            return Json(
                json!({"jsonrpc": "2.0", "id": 1, "result": format!("0x000000000000000000000000{}", &state.owner.lock().await[2..])}),
            );
        }

        let legacy_selector = alloy_primitives::keccak256(b"predictLegacyWalletAddress(bytes32)");

        let wallet = if data.starts_with(&format!(
            "0x{}",
            alloy_primitives::hex::encode(&legacy_selector[..4])
        )) {
            state
                .legacy_wallet
                .lock()
                .await
                .clone()
                .unwrap_or(state.wallet.lock().await.clone())
        } else {
            state.wallet.lock().await.clone()
        };

        format!("0x000000000000000000000000{}", &wallet[2..])
    };

    Json(json!({"jsonrpc": "2.0", "id": 1, "result": result}))
}

async fn position_rpc_response(state: &TestServerState, to: &str, data: &str) -> Option<Value> {
    let call_selector = &data[..10];

    let value = match call_selector {
        "0x70a08231" => Some(*state.collateral_balance.lock().await),
        "0xdd62ed3e" => {
            let spender: alloy_primitives::Address =
                format!("0x{}", &data[data.len() - 40..]).parse().unwrap();
            let allowance = state
                .allowance_overrides
                .lock()
                .await
                .get(&spender)
                .copied();
            Some(match allowance {
                Some(override_val) => override_val,
                None => *state.router_allowance.lock().await,
            })
        }
        "0xe985e9c5" => {
            let operator: alloy_primitives::Address =
                format!("0x{}", &data[data.len() - 40..]).parse().unwrap();
            let approved = state
                .operator_overrides
                .lock()
                .await
                .get(&operator)
                .copied();
            Some(u64::from(match approved {
                Some(override_val) => override_val,
                None => *state.router_operator.lock().await,
            }))
        }
        "0x00fdd58e" => {
            if to.eq_ignore_ascii_case(&format!("{POSITION_MANAGER:#x}")) {
                let outcome = usize::from_str_radix(&data[data.len() - 2..], 16).unwrap();
                Some(state.position_balances.lock().await[outcome])
            } else if to.eq_ignore_ascii_case(&format!("{CONDITIONAL_TOKENS:#x}")) {
                let token_id =
                    alloy_primitives::U256::from_str_radix(&data[data.len() - 64..], 16).unwrap();
                let balance = state
                    .ctf_position_balances
                    .lock()
                    .await
                    .get(&token_id)
                    .copied();
                Some(match balance {
                    Some(override_val) => override_val,
                    None => *state.ctf_default_position_balance.lock().await,
                })
            } else {
                None
            }
        }
        _ => None,
    };

    if let Some(value) = value {
        return Some(json!({"jsonrpc":"2.0", "id":1, "result":format!("0x{value:064x}")}));
    }

    let payout_selector = alloy_primitives::keccak256(b"getPayout(uint256,uint256)");

    if call_selector == format!("0x{}", alloy_primitives::hex::encode(&payout_selector[..4])) {
        return Some(match *state.payout.lock().await {
            Some(value) => json!({"jsonrpc":"2.0", "id":1, "result":format!("0x{value:064x}")}),
            None => {
                json!({"jsonrpc":"2.0", "id":1, "error":{"code":3,"message":"execution reverted"}})
            }
        });
    }

    None
}

#[rstest]
#[tokio::test]
async fn test_concurrent_clients_do_not_sign_competing_wallet_nonces(
    #[values("ctf", "v2", "batch")] operation: &str,
) {
    let v2 = operation == "v2";
    let state = TestServerState {
        market: Arc::new(tokio::sync::Mutex::new(if v2 {
            market_v2_json(1)
        } else {
            market_json(false)
        })),
        ..TestServerState::default()
    };

    let condition = state.market.lock().await["condition_id"]
        .as_str()
        .unwrap()
        .to_string();
    let addr = start_mock_server(state.clone()).await;
    let first = position_client(&addr);
    let second = position_client(&addr);
    let (a, b) = tokio::join!(
        async {
            if operation == "batch" {
                first
                    .redeem_positions_batch(&[&condition, &condition])
                    .await
            } else {
                first.split_position(&condition, dec!(1)).await
            }
        },
        second.merge_positions(&condition, if v2 { dec!(0.5) } else { dec!(2) }),
    );
    assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
    let err = a.err().or_else(|| b.err()).unwrap();
    assert!(err.to_string().contains("nonce has not advanced"));
    assert_eq!(state.submit_count.load(Ordering::SeqCst), 1);
    assert_eq!(
        state.last_submit.lock().await.as_ref().unwrap()["nonce"],
        "7"
    );
}

#[rstest]
#[tokio::test]
async fn test_ambiguous_submit_blocks_recreated_client(#[values(false, true)] v2: bool) {
    let state = TestServerState {
        market: Arc::new(tokio::sync::Mutex::new(if v2 {
            market_v2_json(1)
        } else {
            market_json(false)
        })),
        ..TestServerState::default()
    };

    let condition = state.market.lock().await["condition_id"]
        .as_str()
        .unwrap()
        .to_string();
    *state.submit_empty_body.lock().await = true;
    let addr = start_mock_server(state.clone()).await;
    let client = position_client(&addr);
    client
        .split_position(&condition, dec!(1))
        .await
        .unwrap_err();
    drop(client);
    let err = position_client(&addr)
        .split_position(&condition, dec!(1))
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("Previous Deposit Wallet submit outcome is unknown")
    );
    assert_eq!(state.submit_count.load(Ordering::SeqCst), 1);
}

#[rstest]
#[tokio::test]
async fn test_cancelled_submit_retains_wallet_reservation() {
    let state = TestServerState::default();
    *state.submit_delay.lock().await = Duration::from_secs(10);
    let addr = start_mock_server(state.clone()).await;

    let task = tokio::spawn(async move {
        position_client(&addr)
            .split_position(CONDITION_ID, dec!(1))
            .await
    });

    wait_until_async(
        || async { state.submit_count.load(Ordering::SeqCst) == 1 },
        Duration::from_secs(2),
    )
    .await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let err = position_client(&addr)
        .merge_positions(CONDITION_ID, dec!(1))
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("Previous Deposit Wallet submit outcome is unknown")
    );
    assert_eq!(state.submit_count.load(Ordering::SeqCst), 1);
}

#[rstest]
#[tokio::test]
async fn test_terminal_submission_allows_advanced_nonce(#[values(false, true)] v2: bool) {
    let state = TestServerState {
        market: Arc::new(tokio::sync::Mutex::new(if v2 {
            market_v2_json(1)
        } else {
            market_json(false)
        })),
        ..TestServerState::default()
    };

    let condition = state.market.lock().await["condition_id"]
        .as_str()
        .unwrap()
        .to_string();
    let addr = start_mock_server(state.clone()).await;
    let client = position_client(&addr);
    client.split_position(&condition, dec!(1)).await.unwrap();
    *state.nonce.lock().await = json!({"nonce":"8"});
    client.merge_positions(&condition, dec!(1)).await.unwrap();
    assert_eq!(state.submit_count.load(Ordering::SeqCst), 2);
    assert_eq!(
        state.last_submit.lock().await.as_ref().unwrap()["nonce"],
        "8"
    );
}

#[rstest]
#[case("wrong_wallet")]
#[case("wrong_owner")]
#[case("undeployed")]
#[case("rpc_error")]
#[case("empty_identity")]
#[case("reverted_identity")]
#[tokio::test]
async fn test_wallet_validation_prevents_submission(
    #[case] failure: &str,
    #[values(false, true)] v2: bool,
) {
    let state = TestServerState {
        market: Arc::new(tokio::sync::Mutex::new(if v2 {
            market_v2_json(1)
        } else {
            market_json(false)
        })),
        ..TestServerState::default()
    };

    let condition = state.market.lock().await["condition_id"]
        .as_str()
        .unwrap()
        .to_string();
    let addr = start_mock_server(state.clone()).await;

    match failure {
        "wrong_wallet" => *state.wallet.lock().await = TEST_SIGNER.into(),
        "wrong_owner" => *state.owner.lock().await = TEST_DEPOSIT_WALLET.into(),
        "undeployed" => {
            *state.rpc_code.lock().await = "0x".into();
            *state.rpc_identity.lock().await =
                Some(json!({"jsonrpc": "2.0", "id": 1, "result": "0x"}));
        }
        "empty_identity" => {
            *state.rpc_identity.lock().await =
                Some(json!({"jsonrpc": "2.0", "id": 1, "result": "0x"}));
        }
        "reverted_identity" => {
            *state.rpc_identity.lock().await = Some(
                json!({"jsonrpc": "2.0", "id": 1, "error": {"code": -32000, "message": "revert at https://rpc.example/dummy-provider-secret"}}),
            );
        }
        "rpc_error" => *state.rpc_error.lock().await = true,
        _ => unreachable!(),
    }

    let err = position_client(&addr)
        .split_position(&condition, dec!(1))
        .await
        .unwrap_err();

    let expected = match failure {
        "wrong_wallet" => "not a canonical Deposit Wallet",
        "wrong_owner" => "signer is not its owner",
        "undeployed" => "not deployed",
        "empty_identity" => "Safe and Proxy wallets are unsupported",
        "reverted_identity" => "Deposit Wallet identity call failed",
        _ => "Polygon RPC",
    };

    assert!(err.to_string().contains(expected));
    assert!(!err.to_string().contains("dummy-provider-secret"));

    if failure == "reverted_identity" {
        assert!(err.to_string().contains("code -32000"));
    }

    assert_eq!(state.submit_count.load(Ordering::SeqCst), 0);
}

#[rstest]
#[tokio::test]
async fn test_wallet_validation_accepts_legacy_deposit_wallet() {
    let state = TestServerState::default();
    let addr = start_mock_server(state.clone()).await;
    *state.wallet.lock().await = TEST_SIGNER.into();
    *state.legacy_wallet.lock().await = Some(wallet_address(&addr));
    position_client(&addr)
        .split_position(CONDITION_ID, dec!(1))
        .await
        .unwrap();
    assert_eq!(state.submit_count.load(Ordering::SeqCst), 1);
}

#[cfg(feature = "python")]
#[rstest]
#[case(false)]
#[case(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_python_transaction_id_survives_wait_failure_and_cancel(#[case] cancel: bool) {
    use pyo3::{
        Python,
        types::{PyDict, PyDictMethods, PyModule},
    };

    let state = TestServerState::default();
    *state.poll_statuses.lock().await = VecDeque::from([StatusCode::NOT_FOUND]);
    let addr = start_mock_server(state).await;
    let wallet = wallet_address(&addr);
    Python::initialize();
    Python::attach(|py| {
        static MODULE: std::sync::OnceLock<pyo3::Py<PyModule>> = std::sync::OnceLock::new();

        let module = MODULE.get_or_init(|| {
            let module = PyModule::new(py, "polymarket").unwrap();
            nautilus_polymarket::python::polymarket(py, &module).unwrap();
            module.unbind()
        });

        let locals = PyDict::new(py);
        locals.set_item("polymarket", module.bind(py)).unwrap();
        locals.set_item("private_key", TEST_PRIVATE_KEY).unwrap();
        locals.set_item("signer", TEST_SIGNER).unwrap();
        locals.set_item("wallet", wallet).unwrap();
        locals.set_item("url", format!("http://{addr}")).unwrap();
        locals.set_item("condition_id", CONDITION_ID).unwrap();
        locals.set_item("cancel", cancel).unwrap();
        let code = c"import asyncio
from decimal import Decimal
async def check():
    client = polymarket.PolymarketPositionClient(private_key=private_key, funder=wallet, relayer_api_key='dummy-key', relayer_api_key_address=signer, base_url_relayer=url, base_url_clob=url, base_url_rpc=url, timeout_secs=2)
    tx = await client.split_position(condition_id, Decimal('1'))
    assert tx.transaction_id == 'tx-1'
    future = tx.wait()
    if cancel:
        future.cancel()
    try:
        await future
    except (asyncio.CancelledError, ValueError):
        pass
    else:
        raise AssertionError('wait must fail or cancel')
    assert tx.transaction_id == 'tx-1'
    assert 'tx-1' in repr(tx)
    try:
        tx.wait()
    except ValueError:
        pass
    else:
        raise AssertionError('second wait must fail')
asyncio.run(check())";
        py.run(code, Some(&locals), Some(&locals)).unwrap();
    });
}

#[rstest]
#[tokio::test]
async fn test_v2_trading_approvals_use_holder_batch_and_explicit_pusd_limit() {
    let state = TestServerState::default();
    let addr = start_mock_server(state.clone()).await;
    let client = position_client(&addr);
    client.approve_v2_trading(dec!(12.345678)).await.unwrap();
    let submit = state.last_submit.lock().await.clone().unwrap();
    assert_eq!(submit["type"], "WALLET");
    assert_eq!(submit["from"], TEST_SIGNER);
    assert_eq!(submit["nonce"], "7");
    assert_eq!(
        submit["depositWalletParams"]["depositWallet"],
        wallet_address(&addr)
    );
    let calls = submit["depositWalletParams"]["calls"].as_array().unwrap();
    assert_eq!(
        calls,
        &vec![
            json!({"target": format!("{POLYMARKET_COLLATERAL_TOKEN:#x}"), "value": "0",
            "data": format!("0x095ea7b3{:0>64}{:064x}", format!("{EXCHANGE_V3:x}"), 12_345_678_u64)}),
            json!({"target": format!("{POSITION_MANAGER:#x}"), "value": "0",
            "data": format!("0xa22cb465{:0>64}{:064x}", format!("{EXCHANGE_V3:x}"), 1_u64)}),
        ]
    );
    assert_eq!(state.submit_count.load(Ordering::SeqCst), 1);
}

#[rstest]
#[case(dec!(0))]
#[case(dec!(-1))]
#[case(dec!(0.0000001))]
#[tokio::test]
async fn test_v2_trading_approvals_refuse_invalid_limits_before_submit(
    #[case] limit: rust_decimal::Decimal,
) {
    let state = TestServerState::default();
    let addr = start_mock_server(state.clone()).await;
    let error = position_client(&addr)
        .approve_v2_trading(limit)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("pUSD amount must be"));
    assert_eq!(state.submit_count.load(Ordering::SeqCst), 0);
}

#[rstest]
#[case("split")]
#[case("merge")]
#[case("redeem_yes")]
#[case("redeem_no")]
#[tokio::test]
async fn test_v2_operations_use_router_and_asset_holder(
    #[case] operation: &str,
    #[values(1_u8, 2_u8)] module: u8,
    #[values(false, true)] native: bool,
) {
    let state = TestServerState::default();
    let market = market_v2_json(module);
    let condition_id = market["condition_id"].as_str().unwrap().to_string();
    *state.market.lock().await = market;
    let addr = start_mock_server(state.clone()).await;
    let client = position_client(&addr);

    let condition = if native {
        &condition_id[..64]
    } else {
        &condition_id
    };

    let amount = dec!(0.654321);

    let (tx, expected) = match operation {
        "split" => (
            client.split_position(condition, amount).await,
            nautilus_polymarket::positions::calldata::encode_split_position_v2(condition, amount),
        ),
        "merge" => (
            client.merge_positions(condition, amount).await,
            nautilus_polymarket::positions::calldata::encode_merge_positions_v2(condition, amount),
        ),
        _ => {
            let outcome = u8::from(operation == "redeem_no");
            (
                client.redeem_position(condition, outcome, amount).await,
                nautilus_polymarket::positions::calldata::encode_redeem_position_v2(
                    condition, outcome, amount,
                ),
            )
        }
    };

    let outcome = tx.unwrap().wait().await.unwrap();
    let expected = expected.unwrap();
    assert_eq!(
        outcome,
        PolymarketPositionOutcome::Confirmed {
            transaction_id: "tx-1".into(),
            transaction_hash: Some("0xabc".into())
        }
    );
    let submit = state.last_submit.lock().await.clone().unwrap();
    assert_eq!(submit["nonce"], "7");
    assert_eq!(
        submit["depositWalletParams"]["depositWallet"],
        wallet_address(&addr)
    );
    assert_eq!(
        submit["depositWalletParams"]["calls"],
        json!([
            {"target":format!("{ROUTER:#x}"),"value":"0","data":format!("{}",expected.data)}
        ])
    );
    assert_eq!(state.submit_count.load(Ordering::Acquire), 1);
    assert_eq!(
        *state.market_requests.lock().await,
        vec![condition_id.clone()]
    );
    let reads = state.rpc_reads.lock().await;

    let permission_selector = if operation == "split" {
        "0xdd62ed3e"
    } else {
        "0xe985e9c5"
    };

    let permission = reads
        .iter()
        .find(|read| {
            read["params"][0]["data"]
                .as_str()
                .is_some_and(|data| data.starts_with(permission_selector))
        })
        .unwrap();

    assert_eq!(
        permission["params"][0]["to"],
        format!(
            "{:#x}",
            if operation == "split" {
                POLYMARKET_COLLATERAL_TOKEN
            } else {
                POSITION_MANAGER
            }
        )
    );
    assert_eq!(
        permission["params"][0]["data"],
        format!(
            "{permission_selector}{:0>64}{:0>64}",
            &wallet_address(&addr)[2..],
            format!("{ROUTER:x}")
        )
    );

    let position_zero = alloy_primitives::U256::from_str_radix(&condition_id[2..], 16).unwrap();
    let owner = format!("{:0>64}", &wallet_address(&addr)[2..]);

    let balance_reads: Vec<_> = reads
        .iter()
        .filter(|read| {
            read["params"][0]["data"].as_str().is_some_and(|data| {
                data.starts_with("0x70a08231") || data.starts_with("0x00fdd58e")
            })
        })
        .map(|read| read["params"][0].clone())
        .collect();

    let expected_balances = if operation == "split" {
        vec![json!({
            "to": format!("{POLYMARKET_COLLATERAL_TOKEN:#x}"),
            "data": format!("0x70a08231{owner}"),
        })]
    } else {
        let outcomes = match operation {
            "merge" => vec![0_u8, 1],
            "redeem_yes" => vec![0],
            _ => vec![1],
        };

        outcomes
            .into_iter()
            .map(|outcome| {
                let position = position_zero + alloy_primitives::U256::from(outcome);
                json!({
                    "to": format!("{POSITION_MANAGER:#x}"),
                    "data": format!("0x00fdd58e{owner}{position:064x}"),
                })
            })
            .collect()
    };

    assert_eq!(balance_reads, expected_balances);

    if operation.starts_with("redeem") {
        let selector = alloy_primitives::keccak256(b"getPayout(uint256,uint256)");
        let prefix = format!("0x{}", alloy_primitives::hex::encode(&selector[..4]));

        let payout = reads
            .iter()
            .find(|read| {
                read["params"][0]["data"]
                    .as_str()
                    .is_some_and(|data| data.starts_with(&prefix))
            })
            .unwrap();

        let position =
            position_zero + alloy_primitives::U256::from(u8::from(operation == "redeem_no"));
        assert_eq!(payout["params"][0]["to"], format!("{POSITION_MANAGER:#x}"));
        assert_eq!(
            payout["params"][0]["data"],
            format!("{prefix}{position:064x}{:064x}", 654_321_u64)
        );
    }
}

#[rstest]
#[case("condition")]
#[case("position")]
#[case("outcome")]
#[case("neg_risk")]
#[case("missing_version")]
#[case("combo")]
#[tokio::test]
async fn test_v2_operations_refuse_inconsistent_identity(
    #[case] mutation: &str,
    #[values("split", "merge", "redeem")] operation: &str,
) {
    let state = TestServerState::default();
    let mut market = market_v2_json(1);
    let condition = market["condition_id"].as_str().unwrap().to_string();
    match mutation {
        "condition" => market["condition_id"] = json!(format!("0x01{}00", "34".repeat(30))),
        "position" => market["tokens"][0]["token_id"] = json!("42"),
        "outcome" => market["tokens"][0]["outcome"] = market["tokens"][1]["outcome"].clone(),
        "neg_risk" => market["neg_risk"] = json!(true),
        "missing_version" => {
            market.as_object_mut().unwrap().remove("version");
        }
        "combo" => market["condition_id"] = json!(format!("0x03{}00", "23".repeat(30))),
        _ => unreachable!(),
    }

    *state.market.lock().await = market;
    let addr = start_mock_server(state.clone()).await;
    let client = position_client(&addr);
    let result = match operation {
        "split" => client.split_position(&condition, dec!(1)).await,
        "merge" => client.merge_positions(&condition, dec!(1)).await,
        _ => client.redeem_position(&condition, 0, dec!(1)).await,
    };

    assert!(matches!(result, Err(Error::BadRequest(_))));
    assert_eq!(state.submit_count.load(Ordering::Acquire), 0);
}

#[rstest]
#[case("split", "balance")]
#[case("split", "allowance")]
#[case("merge", "operator")]
#[case("merge", "yes_balance")]
#[case("merge", "no_balance")]
#[case("redeem", "operator")]
#[case("redeem", "no_balance")]
#[tokio::test]
async fn test_v2_operations_refuse_missing_holder_assets_or_permissions(
    #[case] operation: &str,
    #[case] missing: &str,
) {
    let state = TestServerState::default();
    let market = market_v2_json(1);
    let condition = market["condition_id"].as_str().unwrap().to_string();
    *state.market.lock().await = market;
    match missing {
        "balance" => *state.collateral_balance.lock().await = 999_999,
        "allowance" => *state.router_allowance.lock().await = 999_999,
        "operator" => *state.router_operator.lock().await = false,
        "yes_balance" => state.position_balances.lock().await[0] = 999_999,
        "no_balance" => state.position_balances.lock().await[1] = 999_999,
        _ => unreachable!(),
    }

    let addr = start_mock_server(state.clone()).await;
    let client = position_client(&addr);
    let result = match operation {
        "split" => client.split_position(&condition, dec!(1)).await,
        "merge" => client.merge_positions(&condition, dec!(1)).await,
        _ => client.redeem_position(&condition, 1, dec!(1)).await,
    };

    assert!(matches!(result, Err(Error::BadRequest(_))));
    assert_eq!(state.submit_count.load(Ordering::Acquire), 0);
}

#[rstest]
#[case(Some(0), true)]
#[case(None, false)]
#[tokio::test]
async fn test_v2_redemption_distinguishes_zero_from_unavailable_payout(
    #[case] payout: Option<u64>,
    #[case] submitted: bool,
) {
    let state = TestServerState::default();
    let market = market_v2_json(2);
    let condition = market["condition_id"].as_str().unwrap().to_string();
    *state.market.lock().await = market;
    *state.payout.lock().await = payout;
    let addr = start_mock_server(state.clone()).await;
    let result = position_client(&addr)
        .redeem_position(&condition, 1, dec!(1))
        .await;
    assert_eq!(result.is_ok(), submitted);
    assert_eq!(
        state.submit_count.load(Ordering::Acquire),
        usize::from(submitted)
    );
}

#[rstest]
#[tokio::test]
async fn test_v2_legacy_redeem_remains_refused() {
    let state = TestServerState::default();
    let market = market_v2_json(1);
    let condition = market["condition_id"].as_str().unwrap().to_string();
    *state.market.lock().await = market;
    let addr = start_mock_server(state.clone()).await;
    let error = position_client(&addr)
        .redeem_positions(&condition)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("only v1 CTF markets"));
    assert_eq!(state.submit_count.load(Ordering::Acquire), 0);
}

#[rstest]
#[tokio::test]
async fn test_ctf_operations_refuse_mismatched_condition(
    #[values("split", "merge", "redeem")] operation: &str,
) {
    let state = TestServerState::default();
    state.market.lock().await["condition_id"] = json!(format!("0x{}", "dd".repeat(32)));
    let addr = start_mock_server(state.clone()).await;
    let client = position_client(&addr);
    let result = match operation {
        "split" => client.split_position(CONDITION_ID, dec!(1)).await,
        "merge" => client.merge_positions(CONDITION_ID, dec!(1)).await,
        _ => client.redeem_positions(CONDITION_ID).await,
    };

    assert_eq!(
        result.unwrap_err().to_string(),
        "bad request: Market condition ID does not match the requested condition"
    );
    assert_eq!(state.submit_count.load(Ordering::Acquire), 0);
}

#[rstest]
#[tokio::test]
async fn test_v2_redemption_refuses_ctf_market() {
    let state = TestServerState::default();
    let condition = format!("0x01{}00", "23".repeat(30));
    state.market.lock().await["condition_id"] = json!(condition);
    let addr = start_mock_server(state.clone()).await;
    let error = position_client(&addr)
        .redeem_position(&condition, 1, dec!(1))
        .await
        .unwrap_err();

    assert_eq!(
        error.to_string(),
        "bad request: redeem_position requires a V2 market; use redeem_positions for CTF"
    );
    assert_eq!(state.submit_count.load(Ordering::Acquire), 0);
}

#[cfg(feature = "python")]
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_python_redemption_arguments_reach_wallet_submission(
    #[values("v2", "list", "tuple")] input: &str,
) {
    use pyo3::{
        Python,
        types::{PyDict, PyDictMethods, PyModule},
    };

    let state = TestServerState::default();
    let market = if input == "v2" {
        market_v2_json(1)
    } else {
        market_json(false)
    };
    let condition = market["condition_id"].as_str().unwrap().to_string();
    *state.market.lock().await = market;
    let addr = start_mock_server(state.clone()).await;
    Python::initialize();
    Python::attach(|py| {
        let module = PyModule::new(py, "polymarket").unwrap();
        nautilus_polymarket::python::polymarket(py, &module).unwrap();
        let locals = PyDict::new(py);
        locals.set_item("polymarket", module).unwrap();
        locals.set_item("private_key", TEST_PRIVATE_KEY).unwrap();
        locals.set_item("signer", TEST_SIGNER).unwrap();
        locals.set_item("wallet", wallet_address(&addr)).unwrap();
        locals.set_item("url", format!("http://{addr}")).unwrap();
        locals.set_item("condition", &condition).unwrap();
        locals.set_item("input", input).unwrap();
        py.run(c"import asyncio
from decimal import Decimal
async def check():
    client = polymarket.PolymarketPositionClient(private_key=private_key, funder=wallet, relayer_api_key='dummy-key', relayer_api_key_address=signer, base_url_relayer=url, base_url_clob=url, base_url_rpc=url, timeout_secs=2)
    if input == 'v2':
        tx = await client.redeem_position(condition, 1, Decimal('0.123457'))
    else:
        try:
            await client.redeem_positions_batch([])
        except ValueError as e:
            assert 'requires at least one condition' in str(e)
        else:
            raise AssertionError('empty batch must fail')
        conditions = [condition, condition] if input == 'list' else (condition, condition)
        pending = client.redeem_positions_batch(conditions)
        if input == 'list':
            conditions.clear()
        tx = await pending
    result = await tx.wait()
    assert (result.status, result.transaction_id, result.transaction_hash, result.error_msg) == ('confirmed', 'tx-1', '0xabc', None)
asyncio.run(check())", Some(&locals), Some(&locals)).unwrap();
    });

    let submit = state.last_submit.lock().await.clone().unwrap();

    let expected = if input == "v2" {
        nautilus_polymarket::positions::calldata::encode_redeem_position_v2(
            &condition,
            1,
            dec!(0.123457),
        )
    } else {
        nautilus_polymarket::positions::calldata::encode_redeem_positions(&condition, false)
    };
    let expected_data = expected.unwrap().data.to_string();
    let calls = submit["depositWalletParams"]["calls"].as_array().unwrap();
    assert_eq!(calls[0]["data"], expected_data);
    assert_eq!(state.submit_count.load(Ordering::Acquire), 1);
    assert_eq!(calls.len(), if input == "v2" { 1 } else { 2 });
}

fn market_v2_json(module: u8) -> Value {
    let condition = format!("0x{module:02x}{}00", "23".repeat(30));
    let yes = alloy_primitives::U256::from_str_radix(&condition[2..], 16).unwrap();
    json!({"version":"v2", "condition_id":condition, "closed":false, "neg_risk":module == 2,
    "tokens":[
        {"token_id":(yes + alloy_primitives::U256::from(1_u8)).to_string(),"outcome":"No","winner":false},
        {"token_id":yes.to_string(),"outcome":"Yes","winner":false}
    ]})
}

#[tokio::test]
async fn test_rpc_url_is_redacted_from_transport_errors() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        drop(stream);
    });

    let state = TestServerState::default();
    let metadata_addr = start_mock_server(state.clone()).await;
    let client = position_client(&metadata_addr).with_rpc_url(format!(
        "http://{addr}/dummy-path-secret?key=dummy-query-secret"
    ));
    let error = client
        .split_position(CONDITION_ID, dec!(1))
        .await
        .unwrap_err();
    assert_eq!(state.submit_count.load(Ordering::SeqCst), 0);
    assert_eq!(*state.last_submit.lock().await, None);
    server.await.unwrap();
    assert!(matches!(error, Error::Transport(_)));
    let rendered = format!("{error}; {error:?}");
    assert!(!rendered.contains(&addr.to_string()));
    assert!(!rendered.contains("dummy-path-secret"));
    assert!(!rendered.contains("dummy-query-secret"));
}

#[rstest]
#[case(400, false)]
#[case(429, false)]
#[case(500, false)]
#[case(200, true)]
#[tokio::test]
async fn test_rpc_response_errors_do_not_expose_provider_text(
    #[case] status: u16,
    #[case] malformed: bool,
) {
    let secret = "https://rpc.example/dummy-path-secret?key=dummy-query-secret";

    let body = if malformed {
        json!({"jsonrpc": "2.0", "id": secret, "result": "0x"}).to_string()
    } else {
        secret.to_string()
    };

    let app = Router::new().route(
        "/",
        post(move || async move { (StatusCode::from_u16(status).unwrap(), body) }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let state = TestServerState::default();
    let metadata_addr = start_mock_server(state.clone()).await;
    let client = position_client(&metadata_addr).with_rpc_url(format!("http://{addr}/"));

    let error = client
        .split_position(CONDITION_ID, dec!(1))
        .await
        .unwrap_err();
    assert_eq!(state.submit_count.load(Ordering::SeqCst), 0);
    assert_eq!(*state.last_submit.lock().await, None);
    server.abort();
    let rendered = format!("{error}; {error:?}");

    assert!(!rendered.contains("dummy-path-secret"));
    assert!(!rendered.contains("dummy-query-secret"));

    if malformed {
        assert!(
            matches!(error, Error::Decode(ref message) if message == "Polygon RPC returned an invalid response")
        );
    } else {
        match &error {
            Error::Http {
                status: actual,
                message,
            } => {
                assert_eq!(*actual, status);
                assert_eq!(message, "Polygon RPC request failed");
            }
            Error::RateLimit { message, .. } => {
                assert_eq!(status, 429);
                assert_eq!(message, "Polygon RPC request failed");
            }
            other => panic!("Unexpected error: {other:?}"),
        }

        assert_eq!(error.is_retryable(), status == 429 || status == 500);
    }
}

fn v1_neg_risk_market_json(
    condition_id: &str,
    neg_risk_market_id: &str,
    question_index: u8,
    yes_token: &str,
    no_token: &str,
) -> Value {
    let prefix = &neg_risk_market_id[..neg_risk_market_id.len() - 2];
    let question_id = format!("{prefix}{question_index:02x}");
    json!({
        "version": "v1",
        "condition_id": condition_id,
        "closed": false,
        "neg_risk": true,
        "neg_risk_market_id": neg_risk_market_id,
        "question_id": question_id,
        "tokens": [
            {"token_id": yes_token, "outcome": "Yes", "winner": false},
            {"token_id": no_token, "outcome": "No", "winner": false}
        ]
    })
}

fn v2_neg_risk_market_json(arity: u16, condition_index: u16) -> Value {
    let mut bytes = [0x23_u8; 31];
    bytes[0] = 2;
    bytes[17..19].copy_from_slice(&arity.to_be_bytes());
    bytes[29..31].copy_from_slice(&condition_index.to_be_bytes());
    let condition = format!("0x{}00", alloy_primitives::hex::encode(bytes));
    let yes = alloy_primitives::U256::from_str_radix(&condition[2..], 16).unwrap();
    json!({
        "version": "v2",
        "condition_id": condition,
        "closed": false,
        "neg_risk": true,
        "tokens": [
            {"token_id": (yes + alloy_primitives::U256::from(1_u8)).to_string(), "outcome": "No", "winner": false},
            {"token_id": yes.to_string(), "outcome": "Yes", "winner": false}
        ]
    })
}

#[rstest]
#[tokio::test]
async fn test_v1_convert_positions_encodes_bitmask_and_targets_neg_risk_adapter() {
    let state = TestServerState::default();
    let nrm_id = format!("0x{}00", "ab".repeat(31));
    let cid_a = format!("0x{}01", "11".repeat(31));
    let cid_b = format!("0x{}03", "22".repeat(31));
    state.markets_by_condition.lock().await.insert(
        cid_a.clone(),
        v1_neg_risk_market_json(&cid_a, &nrm_id, 0, "1001", "1002"),
    );
    state.markets_by_condition.lock().await.insert(
        cid_b.clone(),
        v1_neg_risk_market_json(&cid_b, &nrm_id, 2, "2001", "2002"),
    );

    let addr = start_mock_server(state.clone()).await;
    let client = position_client(&addr);
    let tx = client
        .convert_positions(&[&cid_a, &cid_b], dec!(1.5))
        .await
        .unwrap();
    let outcome = tx.wait().await.unwrap();
    assert_eq!(
        outcome,
        PolymarketPositionOutcome::Confirmed {
            transaction_id: "tx-1".into(),
            transaction_hash: Some("0xabc".into()),
        }
    );

    let expected = nautilus_polymarket::positions::calldata::encode_convert_positions(
        &nrm_id,
        alloy_primitives::U256::from(0b101_u8),
        dec!(1.5),
    )
    .unwrap();
    let submit = state.last_submit.lock().await.clone().unwrap();
    assert_eq!(
        submit["depositWalletParams"]["calls"],
        json!([
            {
                "target": format!("{NEG_RISK_CTF_COLLATERAL_ADAPTER:#x}"),
                "value": "0",
                "data": format!("{}", expected.data),
            }
        ])
    );
}

#[rstest]
#[tokio::test]
async fn test_v1_convert_positions_rejects_inactive_other_empty_tokens() {
    let state = TestServerState::default();
    let nrm_id = format!("0x{}00", "ab".repeat(31));
    let cid_other = format!("0x{}09", "33".repeat(31));
    state.markets_by_condition.lock().await.insert(
        cid_other.clone(),
        v1_neg_risk_market_json(&cid_other, &nrm_id, 9, "", ""),
    );

    let addr = start_mock_server(state.clone()).await;
    let error = position_client(&addr)
        .convert_positions(&[&cid_other], dec!(1))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::BadRequest(_)));
    assert_eq!(state.submit_count.load(Ordering::Acquire), 0);
}

#[rstest]
#[tokio::test]
async fn test_convert_positions_validation_rejections() {
    let state = TestServerState::default();
    let nrm_a = format!("0x{}00", "aa".repeat(31));
    let nrm_b = format!("0x{}00", "bb".repeat(31));
    let cid_a = format!("0x{}01", "11".repeat(31));
    let cid_b = format!("0x{}02", "22".repeat(31));
    let cid_non_nr = format!("0x{}03", "33".repeat(31));
    let v2_nr = v2_neg_risk_market_json(3, 0);
    let v2_cid = v2_nr["condition_id"].as_str().unwrap().to_string();
    let v2_bin = market_v2_json(1);
    let v2_bin_cid = v2_bin["condition_id"].as_str().unwrap().to_string();

    {
        let mut markets = state.markets_by_condition.lock().await;
        markets.insert(
            cid_a.clone(),
            v1_neg_risk_market_json(&cid_a, &nrm_a, 0, "101", "102"),
        );
        markets.insert(
            cid_b.clone(),
            v1_neg_risk_market_json(&cid_b, &nrm_b, 1, "201", "202"),
        );
        markets.insert(
            cid_non_nr.clone(),
            json!({
                "version": "v1",
                "condition_id": cid_non_nr,
                "closed": false,
                "neg_risk": false,
                "tokens": [
                    {"token_id": "301", "outcome": "Yes", "winner": false},
                    {"token_id": "302", "outcome": "No", "winner": false}
                ]
            }),
        );
        markets.insert(v2_cid.clone(), v2_nr);
        markets.insert(v2_bin_cid.clone(), v2_bin);
    }

    let addr = start_mock_server(state.clone()).await;
    let client = position_client(&addr);

    // Empty condition_ids
    assert!(matches!(
        client.convert_positions(&[], dec!(1)).await,
        Err(Error::BadRequest(_))
    ));
    // Non-neg-risk V1
    assert!(matches!(
        client.convert_positions(&[&cid_non_nr], dec!(1)).await,
        Err(Error::BadRequest(_))
    ));
    // Duplicate V1 condition
    assert!(matches!(
        client.convert_positions(&[&cid_a, &cid_a], dec!(1)).await,
        Err(Error::BadRequest(_))
    ));
    // Mismatched V1 neg_risk_market_id
    assert!(matches!(
        client.convert_positions(&[&cid_a, &cid_b], dec!(1)).await,
        Err(Error::BadRequest(_))
    ));
    // Mixed V1 and V2 protocols
    assert!(matches!(
        client.convert_positions(&[&cid_a, &v2_cid], dec!(1)).await,
        Err(Error::BadRequest(_))
    ));
    // V2 BinaryModule (0x01)
    assert!(matches!(
        client.convert_positions(&[&v2_bin_cid], dec!(1)).await,
        Err(Error::BadRequest(_))
    ));

    assert_eq!(state.submit_count.load(Ordering::Acquire), 0);
}

#[rstest]
#[case::single_leg(1)]
#[case::multi_leg(2)]
#[tokio::test]
async fn test_v2_convert_positions_batches_converts_and_horizontal_merge(#[case] leg_count: usize) {
    let state = TestServerState::default();
    let market0 = v2_neg_risk_market_json(3, 0);
    let market1 = v2_neg_risk_market_json(3, 2);
    let cid0 = market0["condition_id"].as_str().unwrap().to_string();
    let cid1 = market1["condition_id"].as_str().unwrap().to_string();
    {
        let mut markets = state.markets_by_condition.lock().await;
        markets.insert(cid0.clone(), market0);
        markets.insert(cid1.clone(), market1);
    }

    let addr = start_mock_server(state.clone()).await;
    let client = position_client(&addr);
    let amount = dec!(0.5);
    let cids: Vec<&str> = if leg_count == 1 {
        vec![&cid0]
    } else {
        vec![&cid0, &cid1]
    };

    let outcome = client
        .convert_positions(&cids, amount)
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        outcome,
        PolymarketPositionOutcome::Confirmed {
            transaction_id: "tx-1".into(),
            transaction_hash: Some("0xabc".into()),
        }
    );

    let submit = state.last_submit.lock().await.clone().unwrap();
    let calls = submit["depositWalletParams"]["calls"].as_array().unwrap();
    let expected0 =
        nautilus_polymarket::positions::calldata::encode_convert_position_v2(&cid0, amount)
            .unwrap();

    if leg_count == 1 {
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["target"], format!("{ROUTER:#x}"));
        assert_eq!(calls[0]["data"], format!("{}", expected0.data));
    } else {
        let expected1 =
            nautilus_polymarket::positions::calldata::encode_convert_position_v2(&cid1, amount)
                .unwrap();
        let event_bytes = alloy_primitives::hex::decode(&cid0[2..60]).unwrap();
        let event_id = alloy_primitives::FixedBytes::<29>::from_slice(&event_bytes);
        let expected_merge = nautilus_polymarket::positions::calldata::encode_horizontal_merge_v2(
            event_id,
            alloy_primitives::U256::from(500_000_u64),
        )
        .unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[0]["target"], format!("{ROUTER:#x}"));
        assert_eq!(calls[0]["data"], format!("{}", expected0.data));
        assert_eq!(calls[1]["target"], format!("{ROUTER:#x}"));
        assert_eq!(calls[1]["data"], format!("{}", expected1.data));
        assert_eq!(calls[2]["target"], format!("{ROUTER:#x}"));
        assert_eq!(calls[2]["data"], format!("{}", expected_merge.data));
    }

    // Verify Router operator approval and NO balance RPC checks were performed
    let reads = state.rpc_reads.lock().await;
    assert!(reads.iter().any(|read| {
        read["params"][0]["to"] == format!("{POSITION_MANAGER:#x}")
            && read["params"][0]["data"]
                .as_str()
                .is_some_and(|data| data.starts_with("0xe985e9c5"))
    }));
    let no_balance_reads = reads
        .iter()
        .filter(|read| {
            read["params"][0]["to"] == format!("{POSITION_MANAGER:#x}")
                && read["params"][0]["data"]
                    .as_str()
                    .is_some_and(|data| data.starts_with("0x00fdd58e"))
        })
        .count();
    assert_eq!(no_balance_reads, leg_count);
}

#[rstest]
#[case::missing_operator(false, 2_000_000)]
#[case::insufficient_no_balance(true, 499_999)]
#[tokio::test]
async fn test_v2_convert_positions_refuses_missing_operator_or_balance(
    #[case] operator_approved: bool,
    #[case] no_balance: u64,
) {
    let state = TestServerState::default();
    let market = v2_neg_risk_market_json(3, 0);
    let cid = market["condition_id"].as_str().unwrap().to_string();
    state
        .markets_by_condition
        .lock()
        .await
        .insert(cid.clone(), market);
    *state.router_operator.lock().await = operator_approved;
    state.position_balances.lock().await[1] = no_balance;

    let addr = start_mock_server(state.clone()).await;
    let error = position_client(&addr)
        .convert_positions(&[&cid], dec!(0.5))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::BadRequest(_)));
    assert_eq!(state.submit_count.load(Ordering::Acquire), 0);
}

#[rstest]
#[tokio::test]
async fn test_v2_convert_positions_rejects_synthetic_other_condition() {
    let state = TestServerState::default();
    let market_other = v2_neg_risk_market_json(3, 3);
    let cid_other = market_other["condition_id"].as_str().unwrap().to_string();
    state
        .markets_by_condition
        .lock()
        .await
        .insert(cid_other.clone(), market_other);

    let addr = start_mock_server(state.clone()).await;
    let error = position_client(&addr)
        .convert_positions(&[&cid_other], dec!(1))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::BadRequest(_)));
    assert!(error.to_string().contains("synthetic Other"));
    assert_eq!(state.submit_count.load(Ordering::Acquire), 0);
}

#[rstest]
#[case::standard_insufficient_balance(false, true)]
#[case::standard_insufficient_allowance(false, false)]
#[case::neg_risk_insufficient_balance(true, true)]
#[case::neg_risk_insufficient_allowance(true, false)]
#[tokio::test]
async fn test_v1_ctf_split_rejects_insufficient_pusd_or_adapter_allowance_without_locking_wallet(
    #[case] neg_risk: bool,
    #[case] fail_balance: bool,
) {
    let state = TestServerState::default();
    *state.market.lock().await = market_json(neg_risk);
    let expected_adapter = if neg_risk {
        NEG_RISK_CTF_COLLATERAL_ADAPTER
    } else {
        CTF_COLLATERAL_ADAPTER
    };

    if fail_balance {
        *state.collateral_balance.lock().await = 999_999;
    } else {
        state
            .allowance_overrides
            .lock()
            .await
            .insert(expected_adapter, 999_999);
    }

    let addr = start_mock_server(state.clone()).await;
    let client = position_client(&addr);

    let e = client
        .split_position(CONDITION_ID, dec!(1))
        .await
        .unwrap_err();
    assert!(matches!(e, Error::BadRequest(_)));
    if fail_balance {
        assert!(e.to_string().contains("insufficient pUSD"));
    } else {
        assert!(
            e.to_string()
                .contains(&format!("adapter {expected_adapter:#x} is insufficient"))
        );
    }
    assert_eq!(state.submit_count.load(Ordering::Acquire), 0);

    // Fix balance or allowance and verify the same client submits immediately without wallet lock
    if fail_balance {
        *state.collateral_balance.lock().await = 2_000_000;
    } else {
        state
            .allowance_overrides
            .lock()
            .await
            .insert(expected_adapter, 2_000_000);
    }

    let tx = client.split_position(CONDITION_ID, dec!(1)).await.unwrap();
    assert_eq!(tx.transaction_id(), "tx-1");
    assert_eq!(state.submit_count.load(Ordering::Acquire), 1);
}

#[rstest]
#[case::merge_standard_missing_operator("merge_standard", "operator")]
#[case::merge_standard_missing_yes("merge_standard", "yes_balance")]
#[case::merge_standard_missing_no("merge_standard", "no_balance")]
#[case::merge_neg_risk_missing_operator("merge_neg_risk", "operator")]
#[case::convert_missing_operator("convert", "operator")]
#[case::convert_missing_no_balance("convert", "no_balance")]
#[tokio::test]
async fn test_v1_ctf_merge_and_convert_reject_missing_operator_or_token_balance(
    #[case] scenario: &str,
    #[case] missing: &str,
) {
    let state = TestServerState::default();
    let nrm_id = format!("0x{}00", "ab".repeat(31));
    let cid_a = format!("0x{}01", "11".repeat(31));
    let cid_b = format!("0x{}02", "22".repeat(31));

    let expected_operator = match scenario {
        "merge_standard" => {
            *state.market.lock().await = market_json(false);
            CTF_COLLATERAL_ADAPTER
        }
        "merge_neg_risk" => {
            *state.market.lock().await = market_json(true);
            NEG_RISK_CTF_COLLATERAL_ADAPTER
        }
        "convert" => {
            state.markets_by_condition.lock().await.insert(
                cid_a.clone(),
                v1_neg_risk_market_json(&cid_a, &nrm_id, 0, "1001", "1002"),
            );
            state.markets_by_condition.lock().await.insert(
                cid_b.clone(),
                v1_neg_risk_market_json(&cid_b, &nrm_id, 1, "2001", "2002"),
            );
            NEG_RISK_CTF_COLLATERAL_ADAPTER
        }
        _ => unreachable!(),
    };

    match missing {
        "operator" => {
            state
                .operator_overrides
                .lock()
                .await
                .insert(expected_operator, false);
        }
        "yes_balance" => {
            state
                .ctf_position_balances
                .lock()
                .await
                .insert(alloy_primitives::U256::from(1_u64), 999_999);
        }
        "no_balance" => {
            let short_token = if scenario == "convert" {
                2002_u64
            } else {
                2_u64
            };
            state
                .ctf_position_balances
                .lock()
                .await
                .insert(alloy_primitives::U256::from(short_token), 999_999);
        }
        _ => unreachable!(),
    }

    let addr = start_mock_server(state.clone()).await;
    let client = position_client(&addr);

    let result = if scenario == "convert" {
        client.convert_positions(&[&cid_a, &cid_b], dec!(1)).await
    } else {
        client.merge_positions(CONDITION_ID, dec!(1)).await
    };

    let e = result.unwrap_err();
    assert!(matches!(e, Error::BadRequest(_)));
    if missing == "operator" {
        assert!(e.to_string().contains(&format!(
            "adapter {expected_operator:#x} as a ConditionalTokens operator"
        )));
    } else {
        assert!(e.to_string().contains("insufficient CTF position balance"));
    }
    assert_eq!(state.submit_count.load(Ordering::Acquire), 0);

    // Restore approvals and balances and confirm the same client can now submit cleanly
    state.operator_overrides.lock().await.clear();
    state.ctf_position_balances.lock().await.clear();

    let tx = if scenario == "convert" {
        client
            .convert_positions(&[&cid_a, &cid_b], dec!(1))
            .await
            .unwrap()
    } else {
        client.merge_positions(CONDITION_ID, dec!(1)).await.unwrap()
    };
    assert_eq!(tx.transaction_id(), "tx-1");
    assert_eq!(state.submit_count.load(Ordering::Acquire), 1);
}

#[rstest]
#[case::unknown_submit_timeout(true)]
#[case::failed_terminal_unchanged_nonce(false)]
#[tokio::test]
async fn test_wallet_submission_stays_locked_before_deadline_and_unlocks_after_finalized_expiry(
    #[case] timeout_unknown: bool,
) {
    let state = TestServerState::default();

    if timeout_unknown {
        *state.submit_delay.lock().await = Duration::from_millis(1_500);
    } else {
        *state.poll_pages.lock().await = VecDeque::from([
            json!({
                "transaction_id": "tx-1",
                "state": "STATE_FAILED",
                "error_msg": "execution reverted"
            }),
            json!({
                "transaction_id": "tx-1",
                "state": "STATE_FAILED",
                "error_msg": "execution reverted"
            }),
            json!({
                "transaction_id": "tx-1",
                "state": "STATE_FAILED",
                "error_msg": "execution reverted"
            }),
        ]);
    }

    let addr = start_mock_server(state.clone()).await;
    let client = if timeout_unknown {
        position_client_with_timeout(&addr, 1)
    } else {
        position_client(&addr)
    };

    if timeout_unknown {
        let e = client
            .split_position(CONDITION_ID, dec!(1))
            .await
            .unwrap_err();
        assert!(matches!(e, Error::Timeout));
        *state.submit_delay.lock().await = Duration::ZERO;
    } else {
        let tx = client.split_position(CONDITION_ID, dec!(1)).await.unwrap();
        assert_eq!(tx.transaction_id(), "tx-1");
    }

    assert_eq!(state.submit_count.load(Ordering::SeqCst), 1);
    let first_submit = state.last_submit.lock().await.clone().unwrap();
    assert_eq!(first_submit["nonce"], "7");
    let deadline: u64 = first_submit["depositWalletParams"]["deadline"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();

    // At finalized_timestamp == deadline, submission must stay locked
    *state.finalized_timestamp.lock().await = deadline;
    let retry_client = position_client(&addr);
    let e = retry_client
        .split_position(CONDITION_ID, dec!(1))
        .await
        .unwrap_err();

    if timeout_unknown {
        assert!(
            e.to_string()
                .contains("Previous Deposit Wallet submit outcome is unknown; reconcile it before further operations")
        );
    } else {
        assert!(
            e.to_string()
                .contains("Deposit Wallet nonce has not advanced; reconcile the previous submission before further operations")
        );
    }
    assert_eq!(state.submit_count.load(Ordering::SeqCst), 1);

    // Even past deadline, lagging finalized_nonce < previous.nonce must stay locked
    *state.finalized_timestamp.lock().await = deadline + 1;
    *state.finalized_nonce.lock().await = Some(6);
    let e = retry_client
        .split_position(CONDITION_ID, dec!(1))
        .await
        .unwrap_err();

    if timeout_unknown {
        assert!(
            e.to_string()
                .contains("Previous Deposit Wallet submit outcome is unknown; reconcile it before further operations")
        );
    } else {
        assert!(
            e.to_string()
                .contains("Deposit Wallet nonce has not advanced; reconcile the previous submission before further operations")
        );
    }
    assert_eq!(state.submit_count.load(Ordering::SeqCst), 1);

    // Once finalized_timestamp > deadline and finalized_nonce == previous.nonce, lock self-heals and reuses nonce 7
    *state.finalized_nonce.lock().await = Some(7);
    *state.submit_body.lock().await = json!({
        "transactionID": "tx-2",
        "state": "STATE_NEW"
    });
    let recovered = retry_client
        .split_position(CONDITION_ID, dec!(1))
        .await
        .unwrap();
    assert_eq!(recovered.transaction_id(), "tx-2");
    assert_eq!(state.submit_count.load(Ordering::SeqCst), 2);
    assert_eq!(
        state.last_submit.lock().await.as_ref().unwrap()["nonce"],
        "7"
    );
}
