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
    net::SocketAddr,
    sync::{Arc, Mutex},
};

use axum::http::StatusCode;
use nautilus_common::{cache::Cache, signal::Signal};
use nautilus_live::node::LiveNode;
use nautilus_model::{
    enums::{OrderSide, OrderType, TimeInForce},
    orders::OrderTestBuilder,
};
use nautilus_polymarket::common::enums::PolymarketSignatureType;
use rust_decimal_macros::dec;
use serde_json::Value;

use super::*;
use crate::positions::convert_test_client;

const CONVERT_SIGNAL_NAME: &str = "polymarket_convert_complete";

#[derive(Debug, Clone)]
struct ConvertObservation {
    payload: Value,
    available: Decimal,
    open_positions: HashMap<InstrumentId, Decimal>,
}

#[derive(Debug)]
struct ConvertObserver {
    core: StrategyCore,
    account: AccountId,
    tracked_legs: Vec<InstrumentId>,
    observations: Arc<Mutex<Vec<ConvertObservation>>>,
    sell_leg: Option<(InstrumentId, ClientOrderId)>,
    buy_leg: Option<(InstrumentId, ClientOrderId, Quantity, Price)>,
}

impl DataActor for ConvertObserver {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.subscribe_signal(CONVERT_SIGNAL_NAME, None);
        Ok(())
    }

    fn on_signal(&mut self, signal: &Signal) -> anyhow::Result<()> {
        let (available, open_positions) = {
            let cache = self.cache();
            let account = cache.account(&self.account).unwrap();
            let available = account.balance(None).unwrap().free.as_decimal();
            let open_positions = self
                .tracked_legs
                .iter()
                .map(|&instrument_id| {
                    let qty = cache
                        .positions_open(None, Some(&instrument_id), None, Some(&self.account), None)
                        .iter()
                        .map(|position| position.signed_decimal_qty())
                        .sum();
                    (instrument_id, qty)
                })
                .collect();
            (available, open_positions)
        };
        let payload: Value = serde_json::from_str(&signal.value)?;
        self.observations.lock().unwrap().push(ConvertObservation {
            payload,
            available,
            open_positions,
        });

        if let Some((instrument_id, client_order_id)) = self.sell_leg.take() {
            let order = OrderTestBuilder::new(OrderType::Limit)
                .trader_id(TraderId::from(harness::TRADER_ID))
                .strategy_id(StrategyId::from(harness::STRATEGY_ID))
                .instrument_id(instrument_id)
                .client_order_id(client_order_id)
                .side(OrderSide::Sell)
                .price(Price::from("0.5"))
                .quantity(Quantity::from("5.0000"))
                .time_in_force(TimeInForce::Gtc)
                .build();
            self.submit_order(order, None, Some(ClientId::from(POLYMARKET)), None)?;
        }

        if let Some((instrument_id, client_order_id, qty, price)) = self.buy_leg.take() {
            let order = OrderTestBuilder::new(OrderType::Limit)
                .trader_id(TraderId::from(harness::TRADER_ID))
                .strategy_id(StrategyId::from(harness::STRATEGY_ID))
                .instrument_id(instrument_id)
                .client_order_id(client_order_id)
                .side(OrderSide::Buy)
                .price(price)
                .quantity(qty)
                .time_in_force(TimeInForce::Gtc)
                .build();
            self.submit_order(order, None, Some(ClientId::from(POLYMARKET)), None)?;
        }

        Ok(())
    }
}

nautilus_strategy!(ConvertObserver);

fn run_node_with<'a, T: 'a>(
    node: &'a mut LiveNode,
    timeout: Duration,
    drive: impl std::future::Future<Output = T> + 'a,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = T> + 'a>> {
    Box::pin(async move {
        let run = Box::pin(node.run());
        let drive = Box::pin(drive);
        let (result, output) = tokio::time::timeout(timeout, async { tokio::join!(run, drive) })
            .await
            .unwrap();
        result.unwrap();
        output
    })
}

fn convert_node_builder(
    address: SocketAddr,
    wallet: String,
    trader_id: TraderId,
    interval: f64,
    load_ids: Option<Vec<InstrumentId>>,
) -> LiveNodeBuilder {
    let mut execution = execution_config(address);
    execution.signature_type = PolymarketSignatureType::Poly1271;
    execution.funder = Some(wallet);
    execution.position_reconciliation_enabled = true;
    let load_all = load_ids.is_none();
    let instrument_config = PolymarketInstrumentProviderConfig {
        load_all,
        load_ids,
        ..Default::default()
    };
    execution.instrument_config = Some(instrument_config.clone());
    let data = PolymarketDataClientConfig {
        base_url_http: execution.base_url_http.clone(),
        base_url_gamma: execution.base_url_gamma.clone(),
        base_url_data_api: execution.base_url_data_api.clone(),
        base_url_ws: execution.base_url_ws.clone(),
        instrument_config: Some(instrument_config),
        ..Default::default()
    };
    let config = LiveNodeConfig {
        environment: Environment::Live,
        trader_id,
        timeout_reconciliation: DEADLINE,
        delay_post_stop: Duration::from_millis(20),
        exec_engine: LiveExecutionEngineConfig {
            generate_missing_orders: true,
            reconciliation_startup_delay_secs: 0.0,
            position_check_interval_secs: Some(interval),
            position_check_threshold_ms: 0,
            ..Default::default()
        },
        ..Default::default()
    };
    LiveNodeBuilder::from_config(config)
        .unwrap()
        .with_name("PolymarketConvert")
        .add_data_client(None, Box::new(PolymarketDataClientFactory), Box::new(data))
        .unwrap()
        .add_exec_client(
            None,
            Box::new(PolymarketExecutionClientFactory),
            Box::new(execution),
        )
        .unwrap()
}

fn v1_gamma_market(
    condition_id: &str,
    neg_risk_market_id: &str,
    question_index: u8,
    tokens: [&str; 2],
) -> Value {
    let prefix = &neg_risk_market_id[..neg_risk_market_id.len() - 2];
    let question_id = format!("{prefix}{question_index:02x}");
    let mut market = load_json("gamma_market_protocol_v1.json");
    market["id"] = json!(format!("gamma-v1-{question_index}"));
    market["conditionId"] = json!(condition_id);
    market["questionID"] = json!(question_id);
    market["negRisk"] = json!(true);
    market["negRiskMarketID"] = json!(neg_risk_market_id);
    market["outcomes"] = json!(r#"["Yes","No"]"#);
    market["clobTokenIds"] = json!(serde_json::to_string(&tokens).unwrap());
    market["closed"] = json!(false);
    market
}

fn v1_clob_market(
    condition_id: &str,
    neg_risk_market_id: &str,
    question_index: u8,
    tokens: [&str; 2],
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
            {"token_id": tokens[0], "outcome": "Yes", "winner": false},
            {"token_id": tokens[1], "outcome": "No", "winner": false}
        ]
    })
}

fn v2_neg_risk_cid_and_tokens(arity: u16, idx: u16) -> (String, [String; 2]) {
    let mut bytes = [0x66_u8; 31];
    bytes[0] = 2;
    bytes[17..19].copy_from_slice(&arity.to_be_bytes());
    bytes[29..31].copy_from_slice(&idx.to_be_bytes());
    let cid = format!("0x{}00", alloy_primitives::hex::encode(bytes));
    let yes = alloy_primitives::U256::from_str_radix(&cid[2..], 16).unwrap();
    let no = yes + alloy_primitives::U256::from(1_u8);
    (cid, [yes.to_string(), no.to_string()])
}

fn v2_gamma_market(condition_id: &str, tokens: &[String; 2], idx: u16) -> Value {
    let mut market = load_json("gamma_market_protocol_v2.json");
    market["id"] = json!(format!("gamma-v2-{idx}"));
    market["conditionId"] = json!(condition_id);
    market["negRisk"] = json!(true);
    market["outcomes"] = json!(r#"["Yes","No"]"#);
    market["clobTokenIds"] = json!(serde_json::to_string(tokens).unwrap());
    market["positionIds"] = json!(tokens);
    market["closed"] = json!(false);
    market
}

fn v2_clob_market(condition_id: &str, tokens: &[String; 2]) -> Value {
    json!({
        "version": "v2",
        "condition_id": condition_id,
        "closed": false,
        "neg_risk": true,
        "tokens": [
            {"token_id": tokens[1], "outcome": "No", "winner": false},
            {"token_id": tokens[0], "outcome": "Yes", "winner": false}
        ]
    })
}

fn open_qty(cache: &Cache, instrument_id: InstrumentId) -> Decimal {
    let account = AccountId::from(harness::ACCOUNT_ID);
    cache
        .positions_open(None, Some(&instrument_id), None, Some(&account), None)
        .iter()
        .map(|position| position.signed_decimal_qty())
        .sum()
}

fn account_total(cache: &Cache) -> Option<Decimal> {
    let account = AccountId::from(harness::ACCOUNT_ID);
    cache.account(&account).and_then(|account| {
        account
            .balance(None)
            .map(|balance| balance.total.as_decimal())
    })
}

#[rstest]
#[tokio::test]
async fn v1_multi_leg_convert_refreshes_clob_trades_immediately_and_converges() {
    let nrm_id = format!("0x{}00", "ab".repeat(31));
    let cid_a = format!("0x{}01", "11".repeat(31));
    let cid_b = format!("0x{}02", "22".repeat(31));
    let cid_c = format!("0x{}03", "33".repeat(31));
    let tokens_a = ["10001", "10002"];
    let tokens_b = ["20001", "20002"];
    let tokens_c = ["30001", "30002"];

    let no_a = InstrumentId::from(format!("{cid_a}-{}.POLYMARKET", tokens_a[1]).as_str());
    let no_b = InstrumentId::from(format!("{cid_b}-{}.POLYMARKET", tokens_b[1]).as_str());
    let yes_c = InstrumentId::from(format!("{cid_c}-{}.POLYMARKET", tokens_c[0]).as_str());
    let yes_a = InstrumentId::from(format!("{cid_a}-{}.POLYMARKET", tokens_a[0]).as_str());
    let load_ids = vec![yes_a, no_a, no_b, yes_c];

    let state = TestServerState::default();
    state.configure_default_order_success().await;
    state
        .order_response_uses_request_hash
        .store(true, Ordering::Release);
    *state.balance_response.lock().await = json!({"balance": "20000000"});
    *state.orders_response_override.lock().await = Some(json!({"data": [], "next_cursor": "LTE="}));
    *state.trades_response_override.lock().await = Some(json!({"data": [], "next_cursor": "LTE="}));
    *state.gamma_response.lock().await = Some(json!([
        v1_gamma_market(&cid_a, &nrm_id, 0, tokens_a),
        v1_gamma_market(&cid_b, &nrm_id, 1, tokens_b),
        v1_gamma_market(&cid_c, &nrm_id, 2, tokens_c),
    ]));
    {
        let mut cond = state.conditional_balances.lock().await;
        cond.insert(tokens_a[0].into(), json!({"balance": "0"}));
        cond.insert(tokens_a[1].into(), json!({"balance": "10000000"}));
        cond.insert(tokens_b[1].into(), json!({"balance": "10000000"}));
        cond.insert(tokens_c[0].into(), json!({"balance": "0"}));
    }
    *state.positions_response_override.lock().await = Some(json!([
        {"condition_id": cid_a, "token_id": tokens_a[1], "current_size": "10", "avg_price": "0.6"},
        {"condition_id": cid_b, "token_id": tokens_b[1], "current_size": "10", "avg_price": "0.7"}
    ]));

    let address = start_mock_server(state.clone()).await;

    let mut clob_markets = HashMap::new();
    clob_markets.insert(cid_a.clone(), v1_clob_market(&cid_a, &nrm_id, 0, tokens_a));
    clob_markets.insert(cid_b.clone(), v1_clob_market(&cid_b, &nrm_id, 1, tokens_b));
    let fixture = convert_test_client(
        clob_markets,
        json!({"state": "STATE_CONFIRMED", "transaction_id": "tx-conv-v1"}),
        10_000_000,
    )
    .await;
    fixture.submit_gate.enable();

    let account = AccountId::from(harness::ACCOUNT_ID);
    let sell_order_id = ClientOrderId::from("O-CONV-SELL");
    let buy_order_id = ClientOrderId::from("O-CONV-BUY");
    let observations = Arc::new(Mutex::new(Vec::new()));

    let mut node = convert_node_builder(
        address,
        fixture.wallet.clone(),
        TraderId::from(harness::TRADER_ID),
        0.1,
        Some(load_ids),
    )
    .build()
    .unwrap();
    node.add_strategy(ConvertObserver {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(StrategyId::from(harness::STRATEGY_ID)),
            ..Default::default()
        }),
        account,
        tracked_legs: vec![no_a, no_b, yes_c],
        observations: Arc::clone(&observations),
        sell_leg: Some((yes_c, sell_order_id)),
        // Spends 25 pUSD (50 * 0.50), which requires the released +10 pUSD on top of initial 20 pUSD.
        buy_leg: Some((
            yes_a,
            buy_order_id,
            Quantity::from("50.0000"),
            Price::from("0.5"),
        )),
    })
    .unwrap();

    let handle = node.handle();
    let cache = node.kernel().cache.clone();

    let drive = async {
        wait_until_async(
            || async {
                handle.state() == NodeState::Running
                    && open_qty(&cache.borrow(), no_a) == dec!(10)
                    && open_qty(&cache.borrow(), no_b) == dec!(10)
                    && account_total(&cache.borrow()) == Some(dec!(20))
            },
            DEADLINE,
        )
        .await;

        let client = fixture
            .client
            .bind_position_reconciliation(account)
            .unwrap();
        let convert_cids = [cid_a.as_str(), cid_b.as_str()];
        let submit = client.convert_positions(&convert_cids, dec!(10));
        let release_submit = async {
            wait_until_async(|| async { fixture.submit_gate.started() == 1 }, DEADLINE).await;
            // On-chain confirmation updates CLOB collateral and conditional balances before
            // pre-signal refresh runs, while Data API /v2/positions remains stale.
            {
                let mut cond = state.conditional_balances.lock().await;
                cond.insert(tokens_a[1].into(), json!({"balance": "0"}));
                cond.insert(tokens_b[1].into(), json!({"balance": "0"}));
                cond.insert(tokens_c[0].into(), json!({"balance": "10000000"}));
            }
            *state.balance_response.lock().await = json!({"balance": "30000000"});
            fixture.submit_gate.release();
        };
        let (tx, ()) = tokio::join!(submit, release_submit);
        assert_eq!(tx.unwrap().transaction_id(), "tx-conv-v1");

        // Signal must fire with pre-refreshed collateral (30 pUSD) and submit both orders immediately.
        wait_until_async(
            || async {
                !observations.lock().unwrap().is_empty()
                    && cache
                        .borrow()
                        .order(&sell_order_id)
                        .is_some_and(|o| o.status() == OrderStatus::Accepted)
                    && cache
                        .borrow()
                        .order(&buy_order_id)
                        .is_some_and(|o| o.status() == OrderStatus::Accepted)
            },
            DEADLINE,
        )
        .await;

        {
            let observed = observations.lock().unwrap();
            assert_eq!(observed.len(), 1);
            assert_eq!(observed[0].available, dec!(30));
            assert_eq!(observed[0].open_positions[&no_a], Decimal::ZERO);
            assert_eq!(observed[0].open_positions[&no_b], Decimal::ZERO);
            assert_eq!(observed[0].open_positions[&yes_c], dec!(10));
            assert_eq!(observed[0].payload["group_id"], nrm_id);
            assert_eq!(observed[0].payload["transaction_id"], "tx-conv-v1");
            assert_eq!(observed[0].payload["pusd_delta"], "10");
            assert_eq!(
                observed[0].payload["burned_legs"],
                json!([
                    {"instrument_id": no_a.to_string(), "quantity_delta": "-10"},
                    {"instrument_id": no_b.to_string(), "quantity_delta": "-10"},
                ])
            );
            assert_eq!(
                observed[0].payload["minted_legs"],
                json!([
                    {"instrument_id": yes_c.to_string(), "quantity_delta": "10"},
                ])
            );
        }

        // Verify CLOB /balance-allowance/update ran for NO_A, NO_B, YES_C, and COLLATERAL.
        {
            let updates = state.balance_updates.lock().await;
            for token in [tokens_a[1], tokens_b[1], tokens_c[0]] {
                assert!(updates.iter().any(|query| {
                    query.get("asset_type").map(String::as_str) == Some("CONDITIONAL")
                        && query.get("token_id").map(String::as_str) == Some(token)
                }));
            }
            assert!(updates.iter().any(|query| {
                query.get("asset_type").map(String::as_str) == Some("COLLATERAL")
            }));
        }

        // Now Data API drops burned NO_A/NO_B and reports minted YES_C = 10; CLOB conditional matches.
        {
            let mut cond = state.conditional_balances.lock().await;
            cond.insert(tokens_a[1].into(), json!({"balance": "0"}));
            cond.insert(tokens_b[1].into(), json!({"balance": "0"}));
            cond.insert(tokens_c[0].into(), json!({"balance": "10000000"}));
        }
        *state.positions_response_override.lock().await = Some(json!([
            {"condition_id": cid_c, "token_id": tokens_c[0], "current_size": "10", "avg_price": "0.4"}
        ]));

        wait_until_async(
            || async {
                let cache = cache.borrow();
                open_qty(&cache, no_a) == Decimal::ZERO
                    && open_qty(&cache, no_b) == Decimal::ZERO
                    && open_qty(&cache, yes_c) == dec!(10)
                    && account_total(&cache) == Some(dec!(30))
            },
            DEADLINE,
        )
        .await;

        handle.stop();
    };

    run_node_with(&mut node, RUN_TIMEOUT, drive).await;
}

#[rstest]
#[tokio::test]
async fn v2_convert_skips_synthetic_other_and_converges_partial_burn() {
    let (cid0, tokens0) = v2_neg_risk_cid_and_tokens(3, 0);
    let (cid1, tokens1) = v2_neg_risk_cid_and_tokens(3, 1);
    let (cid_other, tokens_other) = v2_neg_risk_cid_and_tokens(3, 3);
    let event_id_hex = format!("0x{}", &cid0[2..60]);

    let no0 = InstrumentId::from(format!("{cid0}-{}.POLYMARKET", tokens0[1]).as_str());
    let yes1 = InstrumentId::from(format!("{cid1}-{}.POLYMARKET", tokens1[0]).as_str());

    let state = TestServerState::default();
    *state.balance_response.lock().await = json!({"balance": "40000000"});
    *state.orders_response_override.lock().await = Some(json!({"data": [], "next_cursor": "LTE="}));
    *state.trades_response_override.lock().await = Some(json!({"data": [], "next_cursor": "LTE="}));
    *state.gamma_response.lock().await = Some(json!([
        v2_gamma_market(&cid0, &tokens0, 0),
        v2_gamma_market(&cid1, &tokens1, 1),
    ]));
    {
        let mut cond = state.conditional_balances.lock().await;
        cond.insert(tokens0[0].clone(), json!({"balance": "0"}));
        cond.insert(tokens0[1].clone(), json!({"balance": "10000000"}));
        cond.insert(tokens1[0].clone(), json!({"balance": "0"}));
        cond.insert(tokens1[1].clone(), json!({"balance": "0"}));
    }
    *state.positions_response_override.lock().await = Some(json!([
        {"condition_id": cid0, "token_id": tokens0[1], "current_size": "10", "avg_price": "0.55"}
    ]));

    let address = start_mock_server(state.clone()).await;

    let mut clob_markets = HashMap::new();
    clob_markets.insert(cid0.clone(), v2_clob_market(&cid0, &tokens0));
    let fixture = convert_test_client(
        clob_markets,
        json!({"state": "STATE_CONFIRMED", "transaction_id": "tx-conv-v2"}),
        10_000_000,
    )
    .await;
    fixture.submit_gate.enable();

    let account = AccountId::from(harness::ACCOUNT_ID);
    let observations = Arc::new(Mutex::new(Vec::new()));

    // Unscoped (load_ids = None) so synthetic V2 Other row must be filtered by reconciliation!
    let mut node = convert_node_builder(
        address,
        fixture.wallet.clone(),
        TraderId::from(harness::TRADER_ID),
        0.1,
        None,
    )
    .build()
    .unwrap();
    node.add_strategy(ConvertObserver {
        core: StrategyCore::new(StrategyConfig::default()),
        account,
        tracked_legs: vec![no0, yes1],
        observations: Arc::clone(&observations),
        sell_leg: None,
        buy_leg: None,
    })
    .unwrap();

    let handle = node.handle();
    let cache = node.kernel().cache.clone();

    let drive = async {
        wait_until_async(
            || async {
                handle.state() == NodeState::Running && open_qty(&cache.borrow(), no0) == dec!(10)
            },
            DEADLINE,
        )
        .await;

        let client = fixture
            .client
            .bind_position_reconciliation(account)
            .unwrap();
        let convert_cids = [&cid0[..64]];
        let submit = client.convert_positions(&convert_cids, dec!(4));
        let release_submit = async {
            wait_until_async(|| async { fixture.submit_gate.started() == 1 }, DEADLINE).await;
            // On-chain confirmation updates CLOB conditional balances while Data API lags.
            {
                let mut cond = state.conditional_balances.lock().await;
                cond.insert(tokens0[1].clone(), json!({"balance": "6000000"}));
                cond.insert(tokens1[0].clone(), json!({"balance": "4000000"}));
            }
            fixture.submit_gate.release();
        };
        let (tx, ()) = tokio::join!(submit, release_submit);
        assert_eq!(tx.unwrap().transaction_id(), "tx-conv-v2");

        wait_until_async(
            || async { !observations.lock().unwrap().is_empty() },
            DEADLINE,
        )
        .await;

        {
            let observed = observations.lock().unwrap();
            assert_eq!(observed.len(), 1);
            assert_eq!(observed[0].open_positions[&no0], dec!(6));
            assert_eq!(observed[0].open_positions[&yes1], dec!(4));
            assert_eq!(observed[0].payload["group_id"], event_id_hex);
            assert_eq!(observed[0].payload["pusd_delta"], "0");
            assert_eq!(
                observed[0].payload["burned_legs"],
                json!([{"instrument_id": no0.to_string(), "quantity_delta": "-4"}])
            );
            assert_eq!(
                observed[0].payload["minted_legs"],
                json!([{"instrument_id": yes1.to_string(), "quantity_delta": "4"}])
            );
        }

        // Data API now reports partial NO_0 = 6, minted YES_1 = 4, AND synthetic V2 Other YES = 4.
        {
            let mut cond = state.conditional_balances.lock().await;
            cond.insert(tokens0[1].clone(), json!({"balance": "6000000"}));
            cond.insert(tokens1[0].clone(), json!({"balance": "4000000"}));
        }
        *state.positions_response_override.lock().await = Some(json!([
            {"condition_id": cid0, "token_id": tokens0[1], "current_size": "6", "avg_price": "0.55"},
            {"condition_id": cid1, "token_id": tokens1[0], "current_size": "4", "avg_price": "0.45"},
            {"condition_id": cid_other, "token_id": tokens_other[0], "current_size": "4", "avg_price": "0.1"}
        ]));

        wait_until_async(
            || async {
                let cache = cache.borrow();
                open_qty(&cache, no0) == dec!(6) && open_qty(&cache, yes1) == dec!(4)
            },
            DEADLINE,
        )
        .await;

        // V2 synthetic Other must be skipped locally without querying CLOB /markets.
        assert!(state.market_queries.lock().await.is_empty());

        handle.stop();
    };

    run_node_with(&mut node, RUN_TIMEOUT, drive).await;
}

#[rstest]
#[tokio::test]
async fn convert_pre_signal_refresh_failure_defers_signal_until_periodic_retry() {
    let nrm_id = format!("0x{}00", "cd".repeat(31));
    let cid_a = format!("0x{}01", "44".repeat(31));
    let cid_b = format!("0x{}02", "55".repeat(31));
    let cid_c = format!("0x{}03", "66".repeat(31));
    let tokens_a = ["40001", "40002"];
    let tokens_b = ["50001", "50002"];
    let tokens_c = ["60001", "60002"];

    let no_a = InstrumentId::from(format!("{cid_a}-{}.POLYMARKET", tokens_a[1]).as_str());
    let no_b = InstrumentId::from(format!("{cid_b}-{}.POLYMARKET", tokens_b[1]).as_str());
    let yes_c = InstrumentId::from(format!("{cid_c}-{}.POLYMARKET", tokens_c[0]).as_str());

    let state = TestServerState::default();
    *state.balance_response.lock().await = json!({"balance": "20000000"});
    *state.orders_response_override.lock().await = Some(json!({"data": [], "next_cursor": "LTE="}));
    *state.trades_response_override.lock().await = Some(json!({"data": [], "next_cursor": "LTE="}));
    *state.gamma_response.lock().await = Some(json!([
        v1_gamma_market(&cid_a, &nrm_id, 0, tokens_a),
        v1_gamma_market(&cid_b, &nrm_id, 1, tokens_b),
        v1_gamma_market(&cid_c, &nrm_id, 2, tokens_c),
    ]));
    {
        let mut cond = state.conditional_balances.lock().await;
        cond.insert(tokens_a[1].into(), json!({"balance": "10000000"}));
        cond.insert(tokens_b[1].into(), json!({"balance": "10000000"}));
        cond.insert(tokens_c[0].into(), json!({"balance": "0"}));
    }
    *state.positions_response_override.lock().await = Some(json!([
        {"condition_id": cid_a, "token_id": tokens_a[1], "current_size": "10", "avg_price": "0.6"},
        {"condition_id": cid_b, "token_id": tokens_b[1], "current_size": "10", "avg_price": "0.7"}
    ]));

    let address = start_mock_server(state.clone()).await;

    let mut clob_markets = HashMap::new();
    clob_markets.insert(cid_a.clone(), v1_clob_market(&cid_a, &nrm_id, 0, tokens_a));
    clob_markets.insert(cid_b.clone(), v1_clob_market(&cid_b, &nrm_id, 1, tokens_b));
    let fixture = convert_test_client(
        clob_markets,
        json!({"state": "STATE_CONFIRMED", "transaction_id": "tx-conv-retry"}),
        10_000_000,
    )
    .await;

    let account = AccountId::from(harness::ACCOUNT_ID);
    let observations = Arc::new(Mutex::new(Vec::new()));

    let mut node = convert_node_builder(
        address,
        fixture.wallet.clone(),
        TraderId::from(harness::TRADER_ID),
        0.1,
        Some(vec![no_a, no_b, yes_c]),
    )
    .build()
    .unwrap();
    node.add_strategy(ConvertObserver {
        core: StrategyCore::new(StrategyConfig::default()),
        account,
        tracked_legs: vec![no_a, no_b, yes_c],
        observations: Arc::clone(&observations),
        sell_leg: None,
        buy_leg: None,
    })
    .unwrap();

    let handle = node.handle();
    let cache = node.kernel().cache.clone();

    let drive = async {
        wait_until_async(
            || async {
                handle.state() == NodeState::Running
                    && open_qty(&cache.borrow(), no_a) == dec!(10)
                    && account_total(&cache.borrow()) == Some(dec!(20))
            },
            DEADLINE,
        )
        .await;

        // Fail /balance-allowance/update during confirmation.
        *state.balance_update_status.lock().await = StatusCode::SERVICE_UNAVAILABLE;

        let client = fixture
            .client
            .bind_position_reconciliation(account)
            .unwrap();
        let tx = client
            .convert_positions(&[&cid_a, &cid_b], dec!(10))
            .await
            .unwrap();
        assert_eq!(tx.transaction_id(), "tx-conv-retry");

        // Wait several periodic position reads; signal must NOT emit while CLOB update fails.
        let initial_reads = state.positions_get_count.load(Ordering::Acquire);
        wait_until_async(
            || async { state.positions_get_count.load(Ordering::Acquire) >= initial_reads + 2 },
            DEADLINE,
        )
        .await;
        assert!(observations.lock().unwrap().is_empty());

        // Restore CLOB updates and reflect post-convert balances; periodic reconciliation must
        // retry and emit once.
        {
            let mut cond = state.conditional_balances.lock().await;
            cond.insert(tokens_a[1].into(), json!({"balance": "0"}));
            cond.insert(tokens_b[1].into(), json!({"balance": "0"}));
            cond.insert(tokens_c[0].into(), json!({"balance": "10000000"}));
        }
        *state.balance_response.lock().await = json!({"balance": "30000000"});
        *state.balance_update_status.lock().await = StatusCode::OK;

        wait_until_async(
            || async { !observations.lock().unwrap().is_empty() },
            DEADLINE,
        )
        .await;
        {
            let observed = observations.lock().unwrap();
            assert_eq!(observed.len(), 1);
            assert_eq!(observed[0].available, dec!(30));
            assert_eq!(observed[0].open_positions[&no_a], Decimal::ZERO);
            assert_eq!(observed[0].open_positions[&no_b], Decimal::ZERO);
            assert_eq!(observed[0].open_positions[&yes_c], dec!(10));
            assert_eq!(observed[0].payload["transaction_id"], "tx-conv-retry");
            assert_eq!(observed[0].payload["pusd_delta"], "10");
        }

        // Additional periodic checks must not duplicate the completion signal.
        let after_reads = state.positions_get_count.load(Ordering::Acquire);
        wait_until_async(
            || async { state.positions_get_count.load(Ordering::Acquire) >= after_reads + 2 },
            DEADLINE,
        )
        .await;
        assert_eq!(observations.lock().unwrap().len(), 1);

        handle.stop();
    };

    run_node_with(&mut node, RUN_TIMEOUT, drive).await;
}

#[rstest]
#[tokio::test]
async fn in_flight_convert_pauses_synthetic_reconciliation_without_double_counting() {
    let nrm_id = format!("0x{}00", "ef".repeat(31));
    let cid_a = format!("0x{}01", "77".repeat(31));
    let cid_b = format!("0x{}02", "88".repeat(31));
    let cid_c = format!("0x{}03", "99".repeat(31));
    let tokens_a = ["70001", "70002"];
    let tokens_b = ["80001", "80002"];
    let tokens_c = ["90001", "90002"];

    let no_a = InstrumentId::from(format!("{cid_a}-{}.POLYMARKET", tokens_a[1]).as_str());
    let no_b = InstrumentId::from(format!("{cid_b}-{}.POLYMARKET", tokens_b[1]).as_str());
    let yes_c = InstrumentId::from(format!("{cid_c}-{}.POLYMARKET", tokens_c[0]).as_str());

    let state = TestServerState::default();
    *state.balance_response.lock().await = json!({"balance": "20000000"});
    *state.orders_response_override.lock().await = Some(json!({"data": [], "next_cursor": "LTE="}));
    *state.trades_response_override.lock().await = Some(json!({"data": [], "next_cursor": "LTE="}));
    *state.gamma_response.lock().await = Some(json!([
        v1_gamma_market(&cid_a, &nrm_id, 0, tokens_a),
        v1_gamma_market(&cid_b, &nrm_id, 1, tokens_b),
        v1_gamma_market(&cid_c, &nrm_id, 2, tokens_c),
    ]));
    {
        let mut cond = state.conditional_balances.lock().await;
        cond.insert(tokens_a[1].into(), json!({"balance": "10000000"}));
        cond.insert(tokens_b[1].into(), json!({"balance": "10000000"}));
        cond.insert(tokens_c[0].into(), json!({"balance": "0"}));
    }
    *state.positions_response_override.lock().await = Some(json!([
        {"condition_id": cid_a, "token_id": tokens_a[1], "current_size": "10", "avg_price": "0.6"},
        {"condition_id": cid_b, "token_id": tokens_b[1], "current_size": "10", "avg_price": "0.7"}
    ]));

    let address = start_mock_server(state.clone()).await;

    let mut clob_markets = HashMap::new();
    clob_markets.insert(cid_a.clone(), v1_clob_market(&cid_a, &nrm_id, 0, tokens_a));
    clob_markets.insert(cid_b.clone(), v1_clob_market(&cid_b, &nrm_id, 1, tokens_b));
    let fixture = convert_test_client(
        clob_markets,
        json!({"state": "STATE_CONFIRMED", "transaction_id": "tx-conv-pause"}),
        10_000_000,
    )
    .await;
    fixture.submit_gate.enable();

    let account = AccountId::from(harness::ACCOUNT_ID);
    let observations = Arc::new(Mutex::new(Vec::new()));

    let mut node = convert_node_builder(
        address,
        fixture.wallet.clone(),
        TraderId::from(harness::TRADER_ID),
        0.1,
        Some(vec![no_a, no_b, yes_c]),
    )
    .build()
    .unwrap();
    node.add_strategy(ConvertObserver {
        core: StrategyCore::new(StrategyConfig::default()),
        account,
        tracked_legs: vec![no_a, no_b, yes_c],
        observations: Arc::clone(&observations),
        sell_leg: None,
        buy_leg: None,
    })
    .unwrap();

    let handle = node.handle();
    let cache = node.kernel().cache.clone();

    let drive = async {
        wait_until_async(
            || async {
                handle.state() == NodeState::Running
                    && open_qty(&cache.borrow(), no_a) == dec!(10)
                    && open_qty(&cache.borrow(), no_b) == dec!(10)
                    && account_total(&cache.borrow()) == Some(dec!(20))
            },
            DEADLINE,
        )
        .await;

        let client = fixture
            .client
            .bind_position_reconciliation(account)
            .unwrap();
        let convert_cids = [cid_a.as_str(), cid_b.as_str()];
        let submit = client.convert_positions(&convert_cids, dec!(10));
        let advance = async {
            wait_until_async(|| async { fixture.submit_gate.started() == 1 }, DEADLINE).await;

            // Venue balances already reflect the convert while submission is still in flight.
            {
                let mut cond = state.conditional_balances.lock().await;
                cond.insert(tokens_a[1].into(), json!({"balance": "0"}));
                cond.insert(tokens_b[1].into(), json!({"balance": "0"}));
                cond.insert(tokens_c[0].into(), json!({"balance": "10000000"}));
            }
            *state.balance_response.lock().await = json!({"balance": "30000000"});
            *state.positions_response_override.lock().await = Some(json!([
                {"condition_id": cid_c, "token_id": tokens_c[0], "current_size": "10", "avg_price": "0.4"}
            ]));

            // Periodic position checks must not prematurely mutate burned or minted legs.
            let reads_before = state.positions_get_count.load(Ordering::Acquire);
            wait_until_async(
                || async { state.positions_get_count.load(Ordering::Acquire) >= reads_before + 3 },
                DEADLINE,
            )
            .await;
            {
                let cache = cache.borrow();
                assert_eq!(open_qty(&cache, no_a), dec!(10));
                assert_eq!(open_qty(&cache, no_b), dec!(10));
                assert_eq!(open_qty(&cache, yes_c), Decimal::ZERO);
            }
            assert!(observations.lock().unwrap().is_empty());

            fixture.submit_gate.release();
        };
        let (tx, ()) = tokio::join!(submit, advance);
        assert_eq!(tx.unwrap().transaction_id(), "tx-conv-pause");

        wait_until_async(
            || async { !observations.lock().unwrap().is_empty() },
            DEADLINE,
        )
        .await;
        {
            let observed = observations.lock().unwrap();
            assert_eq!(observed.len(), 1);
            assert_eq!(observed[0].available, dec!(30));
            assert_eq!(observed[0].open_positions[&no_a], Decimal::ZERO);
            assert_eq!(observed[0].open_positions[&no_b], Decimal::ZERO);
            assert_eq!(observed[0].open_positions[&yes_c], dec!(10));
        }

        // Subsequent periodic reads must preserve exact positions with zero double-counting.
        let reads_after = state.positions_get_count.load(Ordering::Acquire);
        wait_until_async(
            || async { state.positions_get_count.load(Ordering::Acquire) >= reads_after + 3 },
            DEADLINE,
        )
        .await;
        {
            let cache = cache.borrow();
            assert_eq!(open_qty(&cache, no_a), Decimal::ZERO);
            assert_eq!(open_qty(&cache, no_b), Decimal::ZERO);
            assert_eq!(open_qty(&cache, yes_c), dec!(10));
            assert_eq!(account_total(&cache), Some(dec!(30)));
            let yes_positions =
                cache.positions_open(None, Some(&yes_c), None, Some(&account), None);
            assert_eq!(yes_positions.len(), 1);
            assert_eq!(yes_positions[0].trade_ids().len(), 1);
        }
        assert_eq!(observations.lock().unwrap().len(), 1);

        handle.stop();
    };

    run_node_with(&mut node, RUN_TIMEOUT, drive).await;
}
