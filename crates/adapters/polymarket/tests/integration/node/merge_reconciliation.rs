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

use nautilus_common::{cache::Cache, signal::Signal};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_live::node::LiveNode;
use nautilus_model::{
    enums::{OrderSide, OrderType, TimeInForce},
    orders::OrderTestBuilder,
};
use nautilus_polymarket::common::enums::PolymarketSignatureType;
use rust_decimal_macros::dec;
use serde_json::Value;

use super::*;
use crate::positions::{CONDITION_ID, convert_test_client};

const MERGE_SIGNAL_NAME: &str = "polymarket_merge_complete";
const BUY_YES_ORDER_ID: &str = "O-MERGE-BUY-YES";
const BUY_NO_ORDER_ID: &str = "O-MERGE-BUY-NO";

const CTF: MergeMarket = MergeMarket {
    condition: CONDITION_ID,
    tokens: ["12587083653", "57334260846"],
    version: "v1",
    asset_type: "CONDITIONAL",
};
const V2: MergeMarket = MergeMarket {
    condition: "0x0131f13d32416c7b50e8b0d053e9eadc1f000000000000000000000000000000",
    tokens: [
        "540553325476258798445208976709799375689485795743114162957589053057731133440",
        "540553325476258798445208976709799375689485795743114162957589053057731133441",
    ],
    version: "v2",
    asset_type: "CONDITIONAL-V2",
};

#[derive(Clone, Copy, Debug)]
struct MergeMarket {
    condition: &'static str,
    tokens: [&'static str; 2],
    version: &'static str,
    asset_type: &'static str,
}

impl MergeMarket {
    fn legs(self) -> [InstrumentId; 2] {
        self.tokens
            .map(|token| InstrumentId::from(format!("{}-{token}.POLYMARKET", self.condition)))
    }
}

#[derive(Debug, Clone)]
struct MergeObservation {
    payload: Value,
    free: Decimal,
    open_counts: [usize; 2],
    closed_pnls: [Decimal; 2],
}

#[derive(Debug)]
struct MergeObserver {
    core: StrategyCore,
    account: AccountId,
    legs: [InstrumentId; 2],
    observations: Arc<Mutex<Vec<MergeObservation>>>,
}

impl DataActor for MergeObserver {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.subscribe_signal(MERGE_SIGNAL_NAME, None);

        for ((leg, client_order_id), price) in self
            .legs
            .into_iter()
            .zip([BUY_YES_ORDER_ID, BUY_NO_ORDER_ID])
            .zip(["0.42", "0.48"])
        {
            let order = OrderTestBuilder::new(OrderType::Limit)
                .trader_id(TraderId::from(harness::TRADER_ID))
                .strategy_id(StrategyId::from(harness::STRATEGY_ID))
                .instrument_id(leg)
                .client_order_id(ClientOrderId::from(client_order_id))
                .side(OrderSide::Buy)
                .price(Price::from(price))
                .quantity(Quantity::from("10.0000"))
                .time_in_force(TimeInForce::Gtc)
                .build();
            self.submit_order(order, None, Some(ClientId::from(POLYMARKET)), None)?;
        }

        Ok(())
    }

    fn on_signal(&mut self, signal: &Signal) -> anyhow::Result<()> {
        let (free, open_counts, closed_pnls) = {
            let cache = self.cache();
            let account = cache.account(&self.account).unwrap();
            let free = account.balance(None).unwrap().free.as_decimal();
            let open_counts = self.legs.map(|leg| {
                cache
                    .positions_open(None, Some(&leg), None, Some(&self.account), None)
                    .len()
            });
            let closed_pnls = self.legs.map(|leg| {
                cache
                    .positions_closed(None, Some(&leg), None, Some(&self.account), None)
                    .iter()
                    .map(|position| position.realized_pnl.unwrap().as_decimal())
                    .sum()
            });
            (free, open_counts, closed_pnls)
        };
        let payload: Value = serde_json::from_str(&signal.value)?;
        self.observations.lock().unwrap().push(MergeObservation {
            payload,
            free,
            open_counts,
            closed_pnls,
        });
        Ok(())
    }
}

nautilus_strategy!(MergeObserver);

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

fn merge_gamma_market(market: MergeMarket) -> Value {
    let mut gamma = load_json(&format!("gamma_market_protocol_{}.json", market.version));
    gamma["conditionId"] = json!(market.condition);
    gamma["outcomes"] = json!(r#"["Yes","No"]"#);
    gamma["clobTokenIds"] = json!(serde_json::to_string(&market.tokens).unwrap());

    if market.version == "v2" {
        gamma["positionIds"] = json!(market.tokens);
    }
    gamma["closed"] = json!(false);
    gamma
}

fn merge_clob_market(market: MergeMarket) -> Value {
    json!({
        "version": market.version,
        "condition_id": market.condition,
        "closed": false,
        "neg_risk": false,
        "tokens": [
            {"token_id": market.tokens[0], "outcome": "Yes", "winner": false},
            {"token_id": market.tokens[1], "outcome": "No", "winner": false}
        ]
    })
}

fn merge_node_builder(
    address: SocketAddr,
    wallet: String,
    trader_id: TraderId,
    interval: f64,
    market: MergeMarket,
) -> LiveNodeBuilder {
    let mut execution = execution_config(address);
    execution.signature_type = PolymarketSignatureType::Poly1271;
    execution.funder = Some(wallet);
    execution.position_reconciliation_enabled = true;
    let instrument_config = PolymarketInstrumentProviderConfig {
        load_ids: Some(market.legs().to_vec()),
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
        .with_name("PolymarketMerge")
        .add_data_client(None, Box::new(PolymarketDataClientFactory), Box::new(data))
        .unwrap()
        .add_exec_client(
            None,
            Box::new(PolymarketExecutionClientFactory),
            Box::new(execution),
        )
        .unwrap()
}

fn open_qty(cache: &Cache, account: AccountId, instrument_id: InstrumentId) -> Decimal {
    cache
        .positions_open(None, Some(&instrument_id), None, Some(&account), None)
        .iter()
        .map(|position| position.signed_decimal_qty())
        .sum()
}

fn account_free(cache: &Cache, account: AccountId) -> Option<Decimal> {
    cache.account(&account).and_then(|account| {
        account
            .balance(None)
            .map(|balance| balance.free.as_decimal())
    })
}

#[rstest]
#[case::ctf(CTF)]
#[case::v2(V2)]
#[tokio::test]
async fn merge_closes_strategy_netting_positions_refreshes_collateral_and_blocks_stale_data_api(
    #[case] market: MergeMarket,
) {
    let legs = market.legs();
    let account = AccountId::from(harness::ACCOUNT_ID);
    let strategy_id = StrategyId::from(harness::STRATEGY_ID);
    let yes_order_id = ClientOrderId::from(BUY_YES_ORDER_ID);
    let no_order_id = ClientOrderId::from(BUY_NO_ORDER_ID);

    let state = TestServerState::default();
    state.configure_default_order_success().await;
    state
        .order_response_uses_request_hash
        .store(true, Ordering::Release);
    *state.balance_response.lock().await = json!({"balance": "39000000"});
    *state.orders_response_override.lock().await = Some(json!({"data": [], "next_cursor": "LTE="}));
    *state.trades_response_override.lock().await = Some(json!({"data": [], "next_cursor": "LTE="}));
    *state.positions_response_override.lock().await = Some(json!([]));
    *state.gamma_response.lock().await = Some(json!([merge_gamma_market(market)]));

    for token in market.tokens {
        state
            .conditional_balances
            .lock()
            .await
            .insert(token.into(), json!({"balance": "0"}));
    }

    let address = start_mock_server(state.clone()).await;

    let mut clob_markets = HashMap::new();
    clob_markets.insert(market.condition.to_string(), merge_clob_market(market));
    let fixture = convert_test_client(
        clob_markets,
        json!({"state": "STATE_CONFIRMED", "transaction_id": "tx-merge-node"}),
        10_000_000,
    )
    .await;
    fixture.submit_gate.enable();

    let observations = Arc::new(Mutex::new(Vec::new()));
    let mut node = merge_node_builder(
        address,
        fixture.wallet.clone(),
        TraderId::from(harness::TRADER_ID),
        0.1,
        market,
    )
    .build()
    .unwrap();
    node.add_strategy(MergeObserver {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(strategy_id),
            ..Default::default()
        }),
        account,
        legs,
        observations: Arc::clone(&observations),
    })
    .unwrap();

    let handle = node.handle();
    let cache = node.kernel().cache.clone();

    let drive = async {
        wait_until_async(
            || async {
                let cache = cache.borrow();
                handle.state() == NodeState::Running
                    && cache
                        .order(&yes_order_id)
                        .is_some_and(|order| order.status() == OrderStatus::Accepted)
                    && cache
                        .order(&no_order_id)
                        .is_some_and(|order| order.status() == OrderStatus::Accepted)
            },
            DEADLINE,
        )
        .await;

        let (yes_venue_id, no_venue_id) = {
            let cache = cache.borrow();
            (
                cache
                    .order(&yes_order_id)
                    .unwrap()
                    .venue_order_id()
                    .unwrap()
                    .to_string(),
                cache
                    .order(&no_order_id)
                    .unwrap()
                    .venue_order_id()
                    .unwrap()
                    .to_string(),
            )
        };

        let match_time = get_atomic_clock_realtime().get_time_ns().as_seconds();

        for (trade_id, venue_id, token, outcome, price) in [
            (
                "clob-buy-yes",
                yes_venue_id,
                market.tokens[0],
                "Yes",
                "0.42",
            ),
            ("clob-buy-no", no_venue_id, market.tokens[1], "No", "0.48"),
        ] {
            let mut trade = load_json("ws_user_trade_full.json");
            trade["event_type"] = json!("trade");
            trade["id"] = json!(trade_id);
            trade["taker_order_id"] = json!(venue_id);
            trade["market"] = json!(market.condition);
            trade["asset_id"] = json!(token);
            trade["outcome"] = json!(outcome);
            trade["maker_address"] = json!(fixture.wallet);
            trade["maker_orders"] = json!([]);
            trade["side"] = json!("BUY");
            trade["price"] = json!(price);
            trade["size"] = json!("10");
            trade["fee_rate_bps"] = json!("0");
            trade["status"] = json!("CONFIRMED");
            trade["match_time"] = json!(match_time.to_string());
            trade["last_update"] = trade["match_time"].clone();
            state.send_user(trade).await;
        }

        // Reflect the settled buys across CLOB collateral, CLOB conditional balances, and Data API.
        for token in market.tokens {
            state
                .conditional_balances
                .lock()
                .await
                .insert(token.into(), json!({"balance": "10000000"}));
        }
        *state.balance_response.lock().await = json!({"balance": "30000000"});
        *state.positions_response_override.lock().await = Some(json!([
            {
                "condition_id": market.condition,
                "token_id": market.tokens[0],
                "current_size": "10",
                "avg_price": "0.42",
            },
            {
                "condition_id": market.condition,
                "token_id": market.tokens[1],
                "current_size": "10",
                "avg_price": "0.48",
            }
        ]));

        wait_until_async(
            || async {
                let cache = cache.borrow();
                cache
                    .order(&yes_order_id)
                    .is_some_and(|order| order.status() == OrderStatus::Filled)
                    && cache
                        .order(&no_order_id)
                        .is_some_and(|order| order.status() == OrderStatus::Filled)
                    && open_qty(&cache, account, legs[0]) == dec!(10)
                    && open_qty(&cache, account, legs[1]) == dec!(10)
                    && account_free(&cache, account) == Some(dec!(30))
            },
            DEADLINE,
        )
        .await;

        // Verify both open positions are strategy-owned Netting positions before merging.
        {
            let cache = cache.borrow();

            for leg in legs {
                let positions = cache.positions_open(None, Some(&leg), None, Some(&account), None);
                assert_eq!(positions.len(), 1);
                assert_eq!(positions[0].strategy_id, strategy_id);
            }
        }

        let position_client = fixture
            .client
            .bind_position_reconciliation(account)
            .unwrap();
        let condition = if market.version == "v2" {
            market.condition.strip_suffix("00").unwrap()
        } else {
            market.condition
        };
        let updates_before_merge = state.balance_updates.lock().await.len();

        let submit = position_client.merge_positions(condition, dec!(10));
        let release_submit = async {
            wait_until_async(|| async { fixture.submit_gate.started() == 1 }, DEADLINE).await;

            // On-chain confirmation zeroes CLOB conditional balances and credits +10 pUSD on CLOB,
            // while Data API /v2/positions remains lagging with the pre-merge non-zero rows.
            for token in market.tokens {
                state
                    .conditional_balances
                    .lock()
                    .await
                    .insert(token.into(), json!({"balance": "0"}));
            }
            *state.balance_response.lock().await = json!({"balance": "40000000"});
            fixture.submit_gate.release();
        };
        let (tx, ()) = tokio::join!(submit, release_submit);
        assert_eq!(tx.unwrap().transaction_id(), "tx-merge-node");

        wait_until_async(
            || async { !observations.lock().unwrap().is_empty() },
            DEADLINE,
        )
        .await;

        {
            let observed = observations.lock().unwrap();
            let [observation] = observed.as_slice() else {
                panic!("expected exactly one merge completion signal");
            };
            assert_eq!(observation.free, dec!(40));
            assert_eq!(observation.open_counts, [0, 0]);
            assert_eq!(observation.closed_pnls, [dec!(0.8), dec!(0.2)]);
            assert_eq!(
                observation.closed_pnls[0] + observation.closed_pnls[1],
                (dec!(1.00) - (dec!(0.42) + dec!(0.48))) * dec!(10),
            );
            assert_eq!(observation.payload["account_id"], account.to_string());
            assert_eq!(observation.payload["condition_id"], market.condition);
            assert_eq!(observation.payload["transaction_id"], "tx-merge-node");
            assert_eq!(observation.payload["pusd_delta"], "10");
            assert_eq!(
                observation.payload["legs"],
                json!([
                    {"instrument_id": legs[0].to_string(), "quantity_delta": "-10"},
                    {"instrument_id": legs[1].to_string(), "quantity_delta": "-10"},
                ])
            );
        }

        // Verify CLOB /balance-allowance/update ran for both conditional legs and COLLATERAL.
        {
            let updates = state.balance_updates.lock().await;
            let merge_updates = &updates[updates_before_merge..];

            for token in market.tokens {
                assert!(merge_updates.iter().any(|query| {
                    query.get("asset_type").map(String::as_str) == Some(market.asset_type)
                        && query.get("token_id").map(String::as_str) == Some(token)
                }));
            }
            assert!(merge_updates.iter().any(|query| {
                query.get("asset_type").map(String::as_str) == Some("COLLATERAL")
            }));
        }

        // Run at least two periodic position checks while Data API still lags with stale rows:
        // synthetic_blocked must prevent resurrecting the closed YES and NO positions.
        let reads_while_lagging = state.positions_get_count.load(Ordering::Acquire);
        wait_until_async(
            || async {
                state.positions_get_count.load(Ordering::Acquire) >= reads_while_lagging + 2
            },
            DEADLINE,
        )
        .await;
        {
            let cache = cache.borrow();
            assert_eq!(open_qty(&cache, account, legs[0]), Decimal::ZERO);
            assert_eq!(open_qty(&cache, account, legs[1]), Decimal::ZERO);
            assert!(
                cache
                    .positions_open(None, Some(&legs[0]), None, Some(&account), None)
                    .is_empty()
            );
            assert!(
                cache
                    .positions_open(None, Some(&legs[1]), None, Some(&account), None)
                    .is_empty()
            );
        }
        assert_eq!(observations.lock().unwrap().len(), 1);

        // Advance Data API /v2/positions to [] (caught up) and verify the Completed operation
        // retires cleanly with zero duplicate signals or drift.
        *state.positions_response_override.lock().await = Some(json!([]));
        let reads_at_catchup = state.positions_get_count.load(Ordering::Acquire);
        wait_until_async(
            || async { state.positions_get_count.load(Ordering::Acquire) >= reads_at_catchup + 2 },
            DEADLINE,
        )
        .await;

        let cond_updates_after_retire = state
            .balance_updates
            .lock()
            .await
            .iter()
            .filter(|query| query.get("asset_type").map(String::as_str) == Some(market.asset_type))
            .count();
        let reads_after_retire = state.positions_get_count.load(Ordering::Acquire);
        wait_until_async(
            || async {
                state.positions_get_count.load(Ordering::Acquire) >= reads_after_retire + 2
            },
            DEADLINE,
        )
        .await;

        let cond_updates_later = state
            .balance_updates
            .lock()
            .await
            .iter()
            .filter(|query| query.get("asset_type").map(String::as_str) == Some(market.asset_type))
            .count();
        assert_eq!(
            cond_updates_later, cond_updates_after_retire,
            "retired merge operation must stop polling conditional balances",
        );

        {
            let cache = cache.borrow();
            assert!(
                cache
                    .positions_open(None, Some(&legs[0]), None, Some(&account), None)
                    .is_empty()
            );
            assert!(
                cache
                    .positions_open(None, Some(&legs[1]), None, Some(&account), None)
                    .is_empty()
            );
            assert_eq!(account_free(&cache, account), Some(dec!(40)));
        }
        assert_eq!(observations.lock().unwrap().len(), 1);

        handle.stop();
    };

    run_node_with(&mut node, RUN_TIMEOUT, drive).await;
}
