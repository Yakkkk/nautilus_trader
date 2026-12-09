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
    collections::HashSet,
    sync::{Arc, Mutex},
    time::Instant,
};

use axum::http::StatusCode;
use nautilus_common::{cache::Cache, signal::Signal};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_live::node::LiveNode;
use nautilus_model::{
    enums::{OrderSide, OrderType, TimeInForce},
    identifiers::TradeId,
    orders::OrderTestBuilder,
};
use nautilus_polymarket::{
    common::enums::PolymarketSignatureType, positions::PolymarketPositionClient,
};
use rust_decimal_macros::dec;
use serde_json::Value;

use super::*;
use crate::positions::{
    CONDITION_ID, SplitPollObservations, SplitTestClient, TEST_DEPOSIT_WALLET, split_test_client,
};

#[cfg(feature = "test-cache-persistence")]
mod restart;

const CTF: SplitMarket = SplitMarket {
    condition: CONDITION_ID,
    tokens: ["12587083653", "57334260846"],
    version: "v1",
    asset_type: "CONDITIONAL",
};
const V2: SplitMarket = SplitMarket {
    condition: "0x0131f13d32416c7b50e8b0d053e9eadc1f000000000000000000000000000000",
    tokens: [
        "540553325476258798445208976709799375689485795743114162957589053057731133440",
        "540553325476258798445208976709799375689485795743114162957589053057731133441",
    ],
    version: "v2",
    asset_type: "CONDITIONAL-V2",
};

#[derive(Clone, Copy, Debug)]
struct SplitMarket {
    condition: &'static str,
    tokens: [&'static str; 2],
    version: &'static str,
    asset_type: &'static str,
}

impl SplitMarket {
    fn legs(self) -> [InstrumentId; 2] {
        self.tokens
            .map(|token| InstrumentId::from(format!("{}-{token}.POLYMARKET", self.condition)))
    }
}

const SIGNAL_NAME: &str = "polymarket_split_complete";
const SPLIT_TRANSACTION_HASH: &str =
    "0x0c9910aad384d439e8fc48bc632ffbe3370b55c7ac2a3a5676d7d993d2c88504";

#[derive(Debug, PartialEq, Eq)]
struct SplitObservation {
    payload: Value,
    sizes: [Decimal; 2],
    available: Decimal,
}

#[derive(Debug)]
struct SplitObserver {
    core: StrategyCore,
    legs: [InstrumentId; 2],
    account: AccountId,
    observations: Arc<Mutex<Vec<SplitObservation>>>,
}

impl DataActor for SplitObserver {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.subscribe_signal(SIGNAL_NAME, None);
        Ok(())
    }

    fn on_signal(&mut self, signal: &Signal) -> anyhow::Result<()> {
        let cache = self.cache();
        let sizes = self.legs.map(|leg| {
            cache
                .positions_open(None, Some(&leg), None, Some(&self.account), None)
                .iter()
                .map(|position| position.signed_decimal_qty())
                .sum()
        });
        let account = cache.account(&self.account).unwrap();
        let available = account.balance(None).unwrap().free.as_decimal();
        let payload = serde_json::from_str(&signal.value)?;
        self.observations.lock().unwrap().push(SplitObservation {
            payload,
            sizes,
            available,
        });
        Ok(())
    }
}

nautilus_strategy!(SplitObserver);

#[derive(Debug)]
struct SellOnSplit {
    core: StrategyCore,
    instrument_id: InstrumentId,
    client_order_id: ClientOrderId,
}

impl DataActor for SellOnSplit {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.subscribe_signal(SIGNAL_NAME, None);
        Ok(())
    }

    fn on_signal(&mut self, signal: &Signal) -> anyhow::Result<()> {
        let payload: Value = serde_json::from_str(&signal.value)?;
        let leg = payload["legs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|leg| leg["instrument_id"] == self.instrument_id.to_string())
            .unwrap();
        let quantity = Decimal::from_str_exact(leg["quantity_delta"].as_str().unwrap())?;
        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(TraderId::from(harness::TRADER_ID))
            .strategy_id(StrategyId::from(harness::STRATEGY_ID))
            .instrument_id(self.instrument_id)
            .client_order_id(self.client_order_id)
            .side(OrderSide::Sell)
            .price(Price::from("0.5"))
            .quantity(Quantity::from_decimal_dp(quantity / dec!(2), 4)?)
            .time_in_force(TimeInForce::Gtc)
            .build();
        self.submit_order(order, None, Some(ClientId::from(POLYMARKET)), None)
    }
}

nautilus_strategy!(SellOnSplit);

#[rstest]
#[tokio::test]
async fn sell_from_split_signal_before_wallet_reports_converges() {
    let state = TestServerState::default();
    state.configure_default_order_success().await;
    let address = start_split_venue(&state, CTF).await;
    *state.positions_response_override.lock().await = Some(json!([]));
    let SplitTestClient {
        client,
        wallet,
        submit_gate,
        ..
    } = split_test_client(
        CONDITION_ID,
        CTF.tokens,
        CTF.version,
        json!({"state": "STATE_CONFIRMED", "transaction_id": "tx-sell"}),
        None,
    )
    .await;
    submit_gate.enable();

    let legs = CTF.legs();
    let order_id = ClientOrderId::from("O-SPLIT-SELL");
    let mut node = split_node_builder(
        address,
        wallet.clone(),
        TraderId::from(harness::TRADER_ID),
        0.2,
        CTF,
    )
    .build()
    .unwrap();
    node.add_strategy(SellOnSplit {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(StrategyId::from(harness::STRATEGY_ID)),
            ..Default::default()
        }),
        instrument_id: legs[0],
        client_order_id: order_id,
    })
    .unwrap();
    let handle = node.handle();
    let cache = node.kernel().cache.clone();
    let trade_id = TradeId::from("clob-sell-after-split");
    let drive = async {
        wait_until_async(|| async { handle.is_running() }, DEADLINE).await;
        let client = client
            .bind_position_reconciliation(AccountId::from(harness::ACCOUNT_ID))
            .unwrap();
        let submit = client.split_position(CONDITION_ID, dec!(10));
        let release = async {
            wait_until_async(|| async { submit_gate.started() == 1 }, DEADLINE).await;

            for token in CTF.tokens {
                state
                    .conditional_balances
                    .lock()
                    .await
                    .insert(token.into(), json!({"balance": "10000000"}));
            }
            submit_gate.release();
        };
        let (submitted, ()) = tokio::join!(submit, release);
        submitted.unwrap();

        wait_until_async(
            || async {
                cache
                    .borrow()
                    .order(&order_id)
                    .is_some_and(|order| order.status() == OrderStatus::Accepted)
            },
            DEADLINE,
        )
        .await;
        assert_eq!(wallet_in_cache(&cache.borrow(), legs).0, [dec!(10); 2]);
        let mut trade = load_json("ws_user_trade_full.json");
        let match_time = get_atomic_clock_realtime().get_time_ns().as_seconds();
        trade["event_type"] = json!("trade");
        trade["id"] = json!(trade_id.to_string());
        trade["market"] = json!(CONDITION_ID);
        trade["asset_id"] = json!(CTF.tokens[0]);
        trade["maker_address"] = json!(wallet);
        trade["maker_orders"] = json!([]);
        trade["side"] = json!("SELL");
        trade["size"] = json!("5");
        trade["match_time"] = json!(match_time.to_string());
        trade["last_update"] = trade["match_time"].clone();
        state.send_user(trade).await;
        wait_until_async(
            || async {
                cache
                    .borrow()
                    .order(&order_id)
                    .is_some_and(|order| order.status() == OrderStatus::Filled)
            },
            DEADLINE,
        )
        .await;
        set_wallet_balances(&state, CTF, [5_000_000, 10_000_000], 32_500_000).await;
        wait_until_async(
            || async {
                wallet_in_cache(&cache.borrow(), legs) == ([dec!(5), dec!(10)], Some(dec!(32.5)))
            },
            DEADLINE,
        )
        .await;
        assert_eq!(*state.order_post_count.lock().await, 1);
        let cache = cache.borrow();
        let order = cache.order(&order_id).unwrap();
        assert_eq!(order.filled_qty().as_decimal(), dec!(5));
        assert!(order.trade_ids().contains(&&trade_id));
        handle.stop();
    };
    run_node_with(&mut node, RUN_TIMEOUT, drive).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SplitCase {
    Immediate,
    DelayedBalances,
    FlatNet,
    DelayedSubmissionResponse,
    FillDuringReconciliation,
    MissingId,
}

#[rstest]
#[case::ctf_confirmed_on_submit_without_hash(CTF, SplitCase::Immediate)]
#[case::v2_confirmed_on_submit(V2, SplitCase::Immediate)]
#[case::ctf_confirmed_before_wallet_rows(CTF, SplitCase::DelayedBalances)]
#[case::v2_confirmed_before_valid_accumulation_price(V2, SplitCase::DelayedBalances)]
#[case::confirmed_flat_net_after_wallet_activity(CTF, SplitCase::FlatNet)]
#[case::confirmed_after_late_submit_response(CTF, SplitCase::DelayedSubmissionResponse)]
#[case::confirmed_with_new_clob_fill(CTF, SplitCase::FillDuringReconciliation)]
#[case::missing_transaction_id(CTF, SplitCase::MissingId)]
#[tokio::test]
async fn split_aligns_node_cache(#[case] market: SplitMarket, #[case] scenario: SplitCase) {
    let confirmed_on_submit = scenario != SplitCase::MissingId;
    let delayed_balances = scenario == SplitCase::DelayedBalances;
    let leg_already_open = delayed_balances && market.version == "v2";
    let prior_no_qty = Decimal::from(u32::from(leg_already_open));
    let submit = if scenario == SplitCase::Immediate && market.version == "v1" {
        json!({"state": "STATE_CONFIRMED", "transaction_id": "tx-1"})
    } else if confirmed_on_submit {
        json!({"state": "STATE_CONFIRMED", "transaction_id": "tx-1", "transaction_hash": SPLIT_TRANSACTION_HASH})
    } else {
        json!({"state": "STATE_NEW"})
    };
    let SplitTestClient {
        client: position_client,
        wallet,
        submit_count,
        submit_gate,
        nonce,
        rpc_reads,
        ..
    } = split_test_client(
        market.condition,
        market.tokens,
        market.version,
        submit,
        None,
    )
    .await;
    submit_gate.enable();

    let state = TestServerState::default();
    let address = start_split_venue(&state, market).await;
    let leg_already_aligned = scenario == SplitCase::Immediate && market.version == "v2";

    if leg_already_aligned {
        set_wallet_balances(&state, market, [2_250_000, 0], 40_000_000).await;
    }

    if leg_already_open {
        set_wallet_balances_with_prices(
            &state,
            market,
            [0, 1_000_000],
            ["0.5", "0.36"],
            40_000_000,
        )
        .await;
    }
    let account = AccountId::from(harness::ACCOUNT_ID);
    let legs = market.legs();
    let mut node = split_node_builder(
        address,
        wallet.clone(),
        TraderId::from(harness::TRADER_ID),
        0.1,
        market,
    )
    .build()
    .unwrap();
    let observations = attach_split_observer(&mut node, account, legs);
    let handle = node.handle();
    let cache = node.kernel().cache.clone();
    let clob_trade = TradeId::from("real-clob-buy");
    let expected = if delayed_balances {
        ([dec!(2.25), dec!(2.25) + prior_no_qty], Some(dec!(37.25)))
    } else if leg_already_aligned {
        ([dec!(4.50), dec!(2.25)], Some(dec!(37.75)))
    } else if scenario == SplitCase::FlatNet {
        ([Decimal::ZERO; 2], Some(dec!(40)))
    } else if matches!(
        scenario,
        SplitCase::FillDuringReconciliation | SplitCase::MissingId
    ) {
        ([dec!(3.25), dec!(2.25)], Some(dec!(37.25)))
    } else {
        ([dec!(2.25); 2], Some(dec!(37.75)))
    };

    let drive = async {
        wait_until_async(|| async { handle.state() == NodeState::Running }, DEADLINE).await;
        let updates_before_submit = state.balance_updates.lock().await.len();

        if leg_already_aligned {
            assert_eq!(
                wallet_in_cache(&cache.borrow(), legs).0,
                [dec!(2.25), dec!(0)]
            );
        }
        let position_client = position_client
            .bind_position_reconciliation(account)
            .unwrap();
        let buy_match_time = get_atomic_clock_realtime().get_time_ns().as_seconds();
        let condition = if market.version == "v2" {
            market.condition.strip_suffix("00").unwrap()
        } else {
            market.condition
        };
        let submit = position_client.split_position(condition, dec!(2.25));
        let update = async {
            wait_until_async(|| async { submit_gate.started() == 1 }, DEADLINE).await;

            if scenario == SplitCase::DelayedSubmissionResponse {
                set_split_visible(&state, market).await;
                wait_for_wallet_reads(&state, 2).await;
                wait_until_async(
                    || async { wallet_in_cache(&cache.borrow(), legs).1 == Some(dec!(37.75)) },
                    DEADLINE,
                )
                .await;
                assert_eq!(wallet_in_cache(&cache.borrow(), legs).0, [Decimal::ZERO; 2]);
                assert!(observations.lock().unwrap().is_empty());
            } else if delayed_balances {
                // On-chain split updates CLOB conditional balances after /balance-allowance/update,
                // while Data API /v2/positions rows and prices remain delayed.
                let post_split_cond = if leg_already_open {
                    [2_250_000_u64, 3_250_000]
                } else {
                    [2_250_000_u64, 2_250_000]
                };

                for (token, raw) in market.tokens.into_iter().zip(post_split_cond) {
                    state
                        .conditional_balances
                        .lock()
                        .await
                        .insert(token.into(), json!({"balance": raw.to_string()}));
                }
            } else if scenario == SplitCase::Immediate {
                if leg_already_aligned {
                    set_wallet_balances(&state, market, [4_500_000, 2_250_000], 37_750_000).await;
                    let mut positions = state.positions_response_override.lock().await;
                    let rows = positions.as_mut().unwrap().as_array_mut().unwrap();
                    rows[0]["current_size"] = json!("4.4999");
                    rows[1]["current_size"] = json!("2.2499");
                } else {
                    set_split_visible(&state, market).await;
                }
            } else if scenario == SplitCase::FillDuringReconciliation {
                set_split_visible(&state, market).await;
                state.trades_request_gate.enable();
            } else if scenario == SplitCase::FlatNet {
                // Unavailable until the callback has seen the projected debit.
                *state.balance_response.lock().await = json!({});
            } else if !confirmed_on_submit {
                publish_clob_buy(&state, &wallet, clob_trade, buy_match_time).await;
                set_wallet_balances(&state, CTF, [1_000_000, 0], 39_500_000).await;
                wait_until_async(
                    || async { filled_leg_ids(&cache.borrow(), legs[0]).contains(&clob_trade) },
                    DEADLINE,
                )
                .await;
                wait_until_async(
                    || async { wallet_in_cache(&cache.borrow(), legs).1 == Some(dec!(39.5)) },
                    DEADLINE,
                )
                .await;
                assert_eq!(
                    wallet_in_cache(&cache.borrow(), legs).0,
                    [dec!(1), Decimal::ZERO]
                );
                set_wallet_balances(&state, market, [3_250_000, 2_250_000], 37_250_000).await;
            }
            submit_gate.release();
        };
        let (submitted, ()) = tokio::join!(submit, update);
        if confirmed_on_submit {
            assert_eq!(submitted.unwrap().transaction_id(), "tx-1");
        } else {
            assert!(
                submitted
                    .unwrap_err()
                    .to_string()
                    .contains("omitted transaction_id")
            );
        }

        if delayed_balances {
            // CLOB still serves the pre-split balances, so the adapter projects the split deltas
            // and local debit synchronously before emitting the completion signal.
            wait_until_async(
                || async { !observations.lock().unwrap().is_empty() },
                DEADLINE,
            )
            .await;
            {
                let observed = observations.lock().unwrap();
                let [observation] = observed.as_slice() else {
                    panic!("expected one confirmation before any split balance is visible");
                };
                assert_eq!(observation.available, dec!(37.75));
                assert_eq!(observation.sizes, [dec!(2.25), dec!(2.25) + prior_no_qty]);
            }

            if market.version == "v1" {
                assert_duplicate_split_is_idempotent(
                    &position_client,
                    condition,
                    &submit_gate,
                    &nonce,
                    &state,
                )
                .await;
                assert_eq!(
                    wallet_in_cache(&cache.borrow(), legs).0,
                    [dec!(2.25), dec!(2.25) + prior_no_qty]
                );
                wait_until_async(
                    || async {
                        cache.borrow().account(&account).is_some_and(|account| {
                            account.balance(None).unwrap().free.as_decimal() == dec!(40)
                        })
                    },
                    DEADLINE,
                )
                .await;
                assert_eq!(observations.lock().unwrap().len(), 1);

                set_wallet_balances(&state, market, [2_250_000; 2], 40_000_000).await;
                *state.balance_response.lock().await = json!({});
                *state.positions_response_override.lock().await = Some(json!([]));
                wait_for_wallet_reads(&state, 5).await;
                assert_eq!(observations.lock().unwrap().len(), 1);
                assert_eq!(wallet_in_cache(&cache.borrow(), legs).0[1], dec!(2.25));

                let conditional = state
                    .conditional_balances
                    .lock()
                    .await
                    .remove(market.tokens[1])
                    .unwrap();
                let updates_before_refresh = state.balance_updates.lock().await.len();

                // The CLOB total can converge while the Data API position row is still absent
                *state.balance_response.lock().await = json!({"balance": "37250000"});
                wait_for_wallet_reads(&state, 2).await;
                wait_until_async(
                    || async { wallet_in_cache(&cache.borrow(), legs).1 == Some(dec!(37.25)) },
                    DEADLINE,
                )
                .await;
                assert!(
                    state.balance_updates.lock().await[updates_before_refresh..]
                        .iter()
                        .all(|query| query.get("asset_type").map(String::as_str)
                            != Some("COLLATERAL")),
                    "waiting for a position price must not force additional collateral updates",
                );
                assert_eq!(observations.lock().unwrap().len(), 1);
                state
                    .conditional_balances
                    .lock()
                    .await
                    .insert(market.tokens[1].into(), conditional);
                assert_eq!(wallet_in_cache(&cache.borrow(), legs).0[1], dec!(2.25));
                wait_for_wallet_reads(&state, 2).await;
                assert_eq!(observations.lock().unwrap().len(), 1);
                assert_eq!(
                    cache
                        .borrow()
                        .positions_open(None, Some(&legs[1]), None, Some(&account), None)
                        .len(),
                    1
                );
                set_wallet_balances_with_prices(
                    &state,
                    market,
                    [2_250_000; 2],
                    ["0.37", "0.63"],
                    37_250_000,
                )
                .await;
            } else {
                let expected_v2_no_avg = (prior_no_qty * dec!(0.36) + dec!(2.25) * dec!(0.50))
                    / (prior_no_qty + dec!(2.25));
                set_wallet_balances_with_prices(
                    &state,
                    market,
                    [2_250_000, 3_250_000],
                    ["0.37", "0"],
                    37_250_000,
                )
                .await;
                wait_for_wallet_reads(&state, 3).await;
                assert_eq!(observations.lock().unwrap().len(), 1);
                assert_eq!(
                    wallet_in_cache(&cache.borrow(), legs).0[1],
                    dec!(2.25) + prior_no_qty
                );
                {
                    let cache = cache.borrow();
                    let positions =
                        cache.positions_open(None, Some(&legs[1]), None, Some(&account), None);
                    assert_eq!(positions.len(), 1);
                    assert_eq!(positions[0].avg_px_open, expected_v2_no_avg);
                    assert_eq!(positions[0].trade_ids().len(), 2);
                }
                set_wallet_balances_with_prices(
                    &state,
                    market,
                    [2_250_000, 3_250_000],
                    ["0.37", "0.63"],
                    37_250_000,
                )
                .await;
            }
        } else if scenario == SplitCase::FlatNet {
            wait_until_async(
                || async { !observations.lock().unwrap().is_empty() },
                DEADLINE,
            )
            .await;
            assert_eq!(observations.lock().unwrap()[0].available, dec!(37.75));
            *state.balance_response.lock().await = json!({"balance": "40000000"});
        } else if scenario == SplitCase::FillDuringReconciliation {
            wait_until_async(
                || async { !observations.lock().unwrap().is_empty() },
                DEADLINE,
            )
            .await;
            // A new CLOB buy lands in wallet balances and triggers fill collection
            set_wallet_balances(&state, market, [3_250_000, 2_250_000], 37_250_000).await;
            wait_until_async(
                || async { state.trades_request_gate.started() == 1 },
                DEADLINE,
            )
            .await;
            // The trade occurred before the query window closed but only becomes visible now.
            publish_clob_buy(&state, &wallet, clob_trade, buy_match_time).await;
            state.trades_request_gate.disable();
            state.trades_request_gate.release();
        }

        wait_until_async(
            || async {
                wallet_in_cache(&cache.borrow(), legs) == expected
                    && (!confirmed_on_submit || !observations.lock().unwrap().is_empty())
            },
            DEADLINE,
        )
        .await;

        if delayed_balances {
            wait_for_wallet_reads(&state, 2).await;
            assert_eq!(observations.lock().unwrap().len(), 1);
            let expected_no_avg = if leg_already_open {
                (prior_no_qty * dec!(0.36) + dec!(2.25) * dec!(0.50)) / (prior_no_qty + dec!(2.25))
            } else {
                dec!(0.50)
            };
            let cache = cache.borrow();

            for (leg, avg) in legs.into_iter().zip([dec!(0.50), expected_no_avg]) {
                let positions = cache.positions_open(None, Some(&leg), None, Some(&account), None);
                assert_eq!(positions.len(), 1);
                assert_eq!(positions[0].avg_px_open, avg);
            }
        } else if scenario == SplitCase::Immediate && market.version == "v1" {
            assert_duplicate_split_is_idempotent(
                &position_client,
                condition,
                &submit_gate,
                &nonce,
                &state,
            )
            .await;
            assert_eq!(
                wallet_in_cache(&cache.borrow(), legs),
                expected,
                "duplicate confirmation changed the converged cache",
            );
            let updates = state.balance_updates.lock().await;
            assert!(updates[updates_before_submit..].iter().all(|query| {
                query
                    .get("token_id")
                    .is_none_or(|token| market.tokens.contains(&token.as_str()))
            }));
        } else if scenario == SplitCase::Immediate
            || scenario == SplitCase::DelayedSubmissionResponse
        {
            // Allow periodic cycles to clear the local debit overlay and confirm no double-counting.
            wait_for_wallet_reads(&state, 2).await;
            assert_eq!(wallet_in_cache(&cache.borrow(), legs), expected);
            assert_eq!(observations.lock().unwrap().len(), 1);
        }
        handle.stop();
    };

    run_node_with(&mut node, RUN_TIMEOUT, drive).await;
    assert_eq!(
        submit_count.load(Ordering::Acquire),
        if matches!(scenario, SplitCase::Immediate | SplitCase::DelayedBalances)
            && market.version == "v1"
        {
            2
        } else {
            1
        }
    );
    assert!(rpc_reads.lock().await.iter().all(|request| {
        request["method"] == "eth_getCode"
            || (request["method"] == "eth_call" && request["params"][1] == "latest")
    }));
    let updates = state.balance_updates.lock().await;
    let collateral_updates = updates
        .iter()
        .filter(|query| {
            query
                .get("asset_type")
                .is_some_and(|value| value == "COLLATERAL")
        })
        .count();

    if scenario == SplitCase::MissingId {
        assert_eq!(
            collateral_updates, 0,
            "missing-ID convergence must use the ordinary collateral GET",
        );
        assert!(
            updates.is_empty(),
            "abandoned unconfirmed split must not trigger conditional balance updates",
        );
    } else {
        for token in market.tokens {
            assert!(updates.iter().any(|query| {
                query
                    .get("asset_type")
                    .is_some_and(|value| value == market.asset_type)
                    && query.get("token_id").is_some_and(|value| value == token)
            }));
        }
        assert!(collateral_updates > 0);
    }
    let observations = observations.lock().unwrap();

    if confirmed_on_submit {
        for leg in legs {
            let real_fill_expected =
                scenario == SplitCase::FillDuringReconciliation && leg == legs[0];
            let trades = filled_leg_ids(&cache.borrow(), leg);
            assert_eq!(trades.contains(&clob_trade), real_fill_expected);
            assert_eq!(
                trades.len(),
                usize::from(scenario != SplitCase::FlatNet)
                    + usize::from(real_fill_expected)
                    + usize::from(leg_already_open && leg == legs[1])
                    + usize::from(leg_already_aligned && leg == legs[0])
            );
        }
        let [observation] = observations.as_slice() else {
            panic!("expected exactly one split completion signal");
        };
        assert_eq!(observation.payload["account_id"], account.to_string());
        assert_eq!(observation.payload["condition_id"], market.condition);
        assert_eq!(observation.payload["transaction_id"], "tx-1");
        assert_eq!(
            observation.payload["pusd_delta"]
                .as_str()
                .unwrap()
                .parse::<Decimal>()
                .unwrap(),
            dec!(-2.25)
        );
        let observed_legs = observation.payload["legs"].as_array().unwrap();
        assert_eq!(observed_legs.len(), 2);

        for leg in legs {
            let entry = observed_legs
                .iter()
                .find(|entry| entry["instrument_id"] == leg.to_string())
                .unwrap();
            assert_eq!(
                entry["quantity_delta"]
                    .as_str()
                    .unwrap()
                    .parse::<Decimal>()
                    .unwrap(),
                dec!(2.25),
            );
        }

        if scenario == SplitCase::DelayedSubmissionResponse {
            assert_eq!(observation.available, dec!(35.50));
            assert_eq!(observation.sizes, [dec!(2.25); 2]);
        }
    } else {
        assert!(observations.is_empty());
        let trades = filled_leg_ids(&cache.borrow(), legs[0]);
        assert_eq!(trades.len(), 2);
        assert!(trades.contains(&clob_trade));
    }
}

#[tokio::test]
async fn v2_split_without_an_opening_price_converges_after_startup() {
    let state = TestServerState::default();
    let address = start_split_venue(&state, V2).await;
    set_wallet_balances_with_prices(&state, V2, [2_250_000; 2], ["0.5", "0"], 37_750_000).await;

    let mut node = split_node_builder(
        address,
        TEST_DEPOSIT_WALLET.to_string(),
        TraderId::from(harness::TRADER_ID),
        0.1,
        V2,
    )
    .build()
    .unwrap();
    let handle = node.handle();
    let cache = node.kernel().cache.clone();
    let legs = V2.legs();
    let drive = async {
        wait_until_async(
            || async { matches!(handle.state(), NodeState::Running | NodeState::Stopped) },
            DEADLINE,
        )
        .await;
        assert_eq!(handle.state(), NodeState::Running);
        assert_eq!(
            wallet_in_cache(&cache.borrow(), legs),
            ([dec!(2.25), Decimal::ZERO], Some(dec!(37.75)))
        );
        set_split_visible(&state, V2).await;
        wait_until_async(
            || async {
                wallet_in_cache(&cache.borrow(), legs) == ([dec!(2.25); 2], Some(dec!(37.75)))
            },
            DEADLINE,
        )
        .await;
        handle.stop();
    };
    run_node_with(&mut node, RUN_TIMEOUT, drive).await;

    for leg in legs {
        assert_eq!(filled_leg_ids(&cache.borrow(), leg).len(), 1);
    }
}

async fn wait_for_wallet_reads(state: &TestServerState, additional: usize) {
    let initial = state.positions_get_count.load(Ordering::Acquire);
    wait_until_async(
        || async { state.positions_get_count.load(Ordering::Acquire) >= initial + additional },
        DEADLINE,
    )
    .await;
}

#[rstest]
#[tokio::test]
async fn slow_split_submission_keeps_polling_while_positions_reconcile() {
    let state = TestServerState::default();
    let address = start_split_venue(&state, CTF).await;
    let polls = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let SplitTestClient {
        client,
        wallet,
        submit_gate,
        poll_pages,
        ..
    } = split_test_client(
        CTF.condition,
        CTF.tokens,
        CTF.version,
        json!({"state": "STATE_EXECUTED", "transaction_id": "tx-1"}),
        Some(SplitPollObservations {
            position_reads: state.positions_get_count.clone(),
            calls: polls.clone(),
        }),
    )
    .await;
    *poll_pages.lock().await = [
        json!({"state": "STATE_EXECUTED", "transaction_id": "tx-1"}),
        json!({"state": "STATE_EXECUTED", "transaction_id": "tx-1"}),
        json!({"state": "STATE_EXECUTED", "transaction_id": "tx-1"}),
        json!({"state": "STATE_CONFIRMED", "transaction_id": "tx-1"}),
    ]
    .into();
    submit_gate.enable();

    let account = AccountId::from(harness::ACCOUNT_ID);
    let legs = CTF.legs();
    let mut node = split_node_builder(
        address,
        wallet,
        TraderId::from(harness::TRADER_ID),
        0.2,
        CTF,
    )
    .build()
    .unwrap();
    let observations = attach_split_observer(&mut node, account, legs);
    let handle = node.handle();
    let cache = node.kernel().cache.clone();

    let drive = async {
        wait_until_async(|| async { handle.state() == NodeState::Running }, DEADLINE).await;
        let client = client.bind_position_reconciliation(account).unwrap();
        let submit = client.split_position(CTF.condition, dec!(2.25));
        let advance = async {
            wait_until_async(|| async { submit_gate.started() == 1 }, DEADLINE).await;
            let waiting_for_submit = tokio::time::Instant::now();
            set_split_visible(&state, CTF).await;
            wait_for_wallet_reads(&state, 2).await;
            assert_eq!(wallet_in_cache(&cache.borrow(), legs).0, [Decimal::ZERO; 2]);
            assert!(observations.lock().unwrap().is_empty());
            assert!(polls.lock().await.is_empty());
            tokio::time::sleep_until(waiting_for_submit + Duration::from_millis(2_100)).await;
            assert_eq!(wallet_in_cache(&cache.borrow(), legs).0, [Decimal::ZERO; 2]);
            let release = Instant::now();
            submit_gate.release();
            wait_until_async(
                || async { !observations.lock().unwrap().is_empty() },
                DEADLINE,
            )
            .await;
            assert!(
                release.elapsed() >= Duration::from_millis(2_900),
                "the configured position cycle must not accelerate polling of this ID",
            );
        };
        let (transaction, ()) = tokio::join!(submit, advance);
        assert_eq!(transaction.unwrap().transaction_id(), "tx-1");
        wait_until_async(
            || async {
                wallet_in_cache(&cache.borrow(), legs) == ([dec!(2.25); 2], Some(dec!(37.75)))
            },
            DEADLINE,
        )
        .await;
        wait_for_wallet_reads(&state, 2).await;
        assert_eq!(polls.lock().await.len(), 4);
        assert_eq!(observations.lock().unwrap().len(), 1);
        assert_eq!(
            wallet_in_cache(&cache.borrow(), legs),
            ([dec!(2.25); 2], Some(dec!(37.75))),
        );
        handle.stop();
    };
    run_node_with(&mut node, RUN_TIMEOUT, drive).await;
}

#[rstest]
#[case::confirmed("STATE_CONFIRMED")]
#[case::failed("STATE_FAILED")]
#[tokio::test]
async fn pending_split_hands_off_to_periodic_check(#[case] terminal_state: &str) {
    let state = TestServerState::default();
    let address = start_split_venue(&state, CTF).await;
    let polls = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let SplitTestClient {
        client,
        wallet,
        submit_count,
        poll_pages,
        poll_statuses,
        ..
    } = split_test_client(
        CTF.condition,
        CTF.tokens,
        CTF.version,
        json!({"state": "STATE_NEW", "transaction_id": "tx-1"}),
        Some(SplitPollObservations {
            position_reads: state.positions_get_count.clone(),
            calls: polls.clone(),
        }),
    )
    .await;
    poll_pages.lock().await.clear();

    let account = AccountId::from(harness::ACCOUNT_ID);
    let legs = CTF.legs();
    let mut node = split_node_builder(
        address,
        wallet.clone(),
        TraderId::from(harness::TRADER_ID),
        0.2,
        CTF,
    )
    .build()
    .unwrap();
    let observations = attach_split_observer(&mut node, account, legs);
    let handle = node.handle();
    let cache = node.kernel().cache.clone();
    let clob_trade = TradeId::from("clob-buy-during-relayer-outage");
    let drive = async {
        wait_until_async(|| async { handle.state() == NodeState::Running }, DEADLINE).await;
        let client = client.bind_position_reconciliation(account).unwrap();
        let started = Instant::now();
        let transaction = client
            .split_position(CONDITION_ID, dec!(2.25))
            .await
            .unwrap();
        assert_eq!(transaction.transaction_id(), "tx-1");
        set_split_visible(&state, CTF).await;

        wait_for_wallet_reads(&state, 2).await;
        wait_until_async(
            || async { wallet_in_cache(&cache.borrow(), legs).1 == Some(dec!(37.75)) },
            DEADLINE,
        )
        .await;
        assert_eq!(wallet_in_cache(&cache.borrow(), legs).0, [Decimal::ZERO; 2]);
        assert!(observations.lock().unwrap().is_empty());
        wait_until_async(
            || async { polls.lock().await.len() >= 20 },
            Duration::from_secs(23),
        )
        .await;
        // The next cycle can take over immediately after the last allowed request.
        wait_until_async(
            || async { polls.lock().await.len() > 20 },
            Duration::from_millis(900),
        )
        .await;
        assert!(
            started.elapsed() >= Duration::from_millis(18_900),
            "the ordinary cycle must wait for the bounded fast polling to finish",
        );
        let settled_read = state.positions_get_count.load(Ordering::Acquire);
        wait_until_async(
            || async {
                polls
                    .lock()
                    .await
                    .iter()
                    .filter(|(round, _)| *round > settled_read)
                    .count()
                    >= 2
            },
            DEADLINE,
        )
        .await;
        assert_eq!(wallet_in_cache(&cache.borrow(), legs).0, [Decimal::ZERO; 2]);

        if terminal_state == "STATE_FAILED" {
            poll_statuses
                .lock()
                .await
                .extend([StatusCode::SERVICE_UNAVAILABLE; 12]);
            let match_time = get_atomic_clock_realtime().get_time_ns().as_seconds();
            publish_clob_buy(&state, &wallet, clob_trade, match_time).await;
            set_wallet_balances(&state, CTF, [3_250_000, 2_250_000], 37_250_000).await;
            wait_until_async(
                || async {
                    poll_statuses.lock().await.len() < 12
                        && filled_leg_ids(&cache.borrow(), legs[0]).contains(&clob_trade)
                },
                DEADLINE,
            )
            .await;
            assert_eq!(
                wallet_in_cache(&cache.borrow(), legs).0,
                [Decimal::ONE, Decimal::ZERO],
                "real CLOB fill must apply immediately while synthetic reconciliation is paused",
            );
            assert!(!poll_statuses.lock().await.is_empty());
            poll_statuses.lock().await.clear();
        }
        poll_pages.lock().await.push_back(json!({
            "state": terminal_state, "transaction_id": "tx-1",
            "transaction_hash": SPLIT_TRANSACTION_HASH,
        }));
        wait_until_async(|| async { poll_pages.lock().await.is_empty() }, DEADLINE).await;
        let expected_final = if terminal_state == "STATE_CONFIRMED" {
            ([dec!(2.25); 2], Some(dec!(37.75)))
        } else {
            ([dec!(3.25), dec!(2.25)], Some(dec!(37.25)))
        };
        wait_until_async(
            || async { wallet_in_cache(&cache.borrow(), legs) == expected_final },
            DEADLINE,
        )
        .await;
        let terminal_poll_count = polls.lock().await.len();
        wait_for_wallet_reads(&state, 3).await;
        assert_eq!(polls.lock().await.len(), terminal_poll_count);
        let rounds = polls
            .lock()
            .await
            .iter()
            .filter(|(round, _)| *round > settled_read)
            .cloned()
            .collect::<Vec<_>>();
        let unique = rounds.iter().collect::<HashSet<_>>();
        assert!(rounds.iter().all(|(_, id)| id == "tx-1"));
        assert_eq!(unique.len(), rounds.len());
        assert!(unique.len() >= 2);
        handle.stop();
    };
    run_node_with(&mut node, Duration::from_secs(35), drive).await;
    assert_eq!(submit_count.load(Ordering::Acquire), 1);
    let observed = observations.lock().unwrap();
    let trades = filled_leg_ids(&cache.borrow(), legs[0]);

    if terminal_state == "STATE_CONFIRMED" {
        assert_eq!(observed.len(), 1);
        assert_eq!(
            (observed[0].sizes, observed[0].available),
            ([dec!(2.25); 2], dec!(35.50))
        );
        assert_eq!(
            wallet_in_cache(&cache.borrow(), legs),
            ([dec!(2.25); 2], Some(dec!(37.75))),
        );
        assert_eq!(trades.len(), 1);
    } else {
        assert!(observed.is_empty());
        assert_eq!(trades.len(), 2);
        assert!(trades.contains(&clob_trade));
        assert_eq!(
            wallet_in_cache(&cache.borrow(), legs),
            ([dec!(3.25), dec!(2.25)], Some(dec!(37.25)))
        );
    }
}

#[tokio::test]
async fn split_during_fill_collection_invalidates_the_position_snapshot() {
    let state = TestServerState::default();
    let address = start_split_venue(&state, CTF).await;
    let fixture = split_test_client(
        CTF.condition,
        CTF.tokens,
        CTF.version,
        json!({"state": "STATE_INVALID", "transaction_id": "tx-invalid"}),
        None,
    )
    .await;
    let account = AccountId::from(harness::ACCOUNT_ID);
    let mut node = split_node_builder(
        address,
        fixture.wallet,
        TraderId::from(harness::TRADER_ID),
        0.1,
        CTF,
    )
    .build()
    .unwrap();
    let handle = node.handle();
    let cache = node.kernel().cache.clone();
    let legs = CTF.legs();
    let drive = async {
        wait_until_async(|| async { handle.state() == NodeState::Running }, DEADLINE).await;
        let client = fixture
            .client
            .bind_position_reconciliation(account)
            .unwrap();
        state.trades_request_gate.enable();
        set_wallet_balances(&state, CTF, [1_000_000, 0], 40_000_000).await;
        wait_until_async(
            || async { state.trades_request_gate.started() == 1 },
            DEADLINE,
        )
        .await;

        let submission = client.split_position(CONDITION_ID, dec!(2.25)).await;
        assert_eq!(submission.unwrap().transaction_id(), "tx-invalid");
        set_wallet_balances(&state, CTF, [3_250_000, 2_250_000], 37_750_000).await;
        state.trades_request_gate.disable();
        state.trades_request_gate.release();

        wait_until_async(
            || async {
                wallet_in_cache(&cache.borrow(), legs)
                    == ([dec!(3.25), dec!(2.25)], Some(dec!(37.75)))
            },
            DEADLINE,
        )
        .await;
        handle.stop();
    };
    run_node_with(&mut node, RUN_TIMEOUT, drive).await;
    assert_eq!(fixture.submit_count.load(Ordering::Acquire), 1);

    for leg in legs {
        // Applying the snapshot from before the split would leave two fills on the YES leg.
        assert_eq!(filled_leg_ids(&cache.borrow(), leg).len(), 1);
    }
}

#[tokio::test]
async fn stopped_execution_client_rejects_a_split_still_in_preflight() {
    let state = TestServerState::default();
    let address = start_split_venue(&state, CTF).await;
    let fixture = split_test_client(
        CTF.condition,
        CTF.tokens,
        CTF.version,
        json!({"state": "STATE_NEW", "transaction_id": "tx-1"}),
        None,
    )
    .await;
    let account = AccountId::from(harness::ACCOUNT_ID);
    let mut node = split_node_builder(
        address,
        fixture.wallet,
        TraderId::from(harness::TRADER_ID),
        60.0,
        CTF,
    )
    .build()
    .unwrap();
    let handle = node.handle();
    fixture.rpc_code_gate.enable();
    let submit = async {
        wait_until_async(|| async { handle.state() == NodeState::Running }, DEADLINE).await;
        let client = fixture
            .client
            .bind_position_reconciliation(account)
            .unwrap();
        client.split_position(CTF.condition, dec!(2.25)).await
    };
    let stop = async {
        wait_until_async(|| async { fixture.rpc_code_gate.started() == 1 }, DEADLINE).await;
        handle.stop();
        wait_until_async(|| async { handle.state() == NodeState::Stopped }, DEADLINE).await;
        fixture.rpc_code_gate.release();
    };
    let (submitted, ()) =
        run_node_with(&mut node, RUN_TIMEOUT, async { tokio::join!(submit, stop) }).await;
    assert!(submitted.is_err());
    assert_eq!(fixture.submit_count.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn split_ending_during_wallet_collection_preserves_the_real_fill() {
    let state = TestServerState::default();
    let address = start_split_venue(&state, CTF).await;
    let fixture = split_test_client(
        CTF.condition,
        CTF.tokens,
        CTF.version,
        json!({"state": "STATE_NEW"}),
        None,
    )
    .await;
    fixture.submit_gate.enable();
    let account = AccountId::from(harness::ACCOUNT_ID);
    let mut node = split_node_builder(
        address,
        fixture.wallet.clone(),
        TraderId::from(harness::TRADER_ID),
        0.1,
        CTF,
    )
    .build()
    .unwrap();
    let handle = node.handle();
    let cache = node.kernel().cache.clone();
    let legs = CTF.legs();
    let trade = TradeId::from("clob-buy-during-wallet-collection");
    let drive = async {
        wait_until_async(|| async { handle.state() == NodeState::Running }, DEADLINE).await;
        let client = fixture
            .client
            .bind_position_reconciliation(account)
            .unwrap();
        let submit = client.split_position(CTF.condition, dec!(2.25));
        let update = async {
            wait_until_async(|| async { fixture.submit_gate.started() == 1 }, DEADLINE).await;
            let match_time = get_atomic_clock_realtime().get_time_ns().as_seconds();
            publish_clob_buy(&state, &fixture.wallet, trade, match_time).await;
            set_wallet_balances(&state, CTF, [1_000_000, 2_250_000], 39_500_000).await;
            state.positions_request_gate.enable();
            wait_until_async(
                || async { state.positions_request_gate.started() == 1 },
                DEADLINE,
            )
            .await;
            fixture.submit_gate.release();
        };
        let (submitted, ()) = tokio::join!(submit, update);
        assert!(
            submitted
                .unwrap_err()
                .to_string()
                .contains("omitted transaction_id")
        );
        // Only the round collected during the split may return. The next Data API read stays
        // gated, so it cannot be the source of the fill that we expect to observe.
        state.positions_request_gate.release();
        wait_until_async(
            || async { filled_leg_ids(&cache.borrow(), legs[0]).contains(&trade) },
            DEADLINE,
        )
        .await;
        assert_eq!(filled_leg_ids(&cache.borrow(), legs[0]), vec![trade]);
        assert!(filled_leg_ids(&cache.borrow(), legs[1]).is_empty());
        state.positions_request_gate.disable();
        state.positions_request_gate.release();
        handle.stop();
    };
    run_node_with(&mut node, RUN_TIMEOUT, drive).await;
}

#[tokio::test]
async fn missing_wallet_row_uses_explicit_conditional_quantity() {
    let state = TestServerState::default();
    let address = start_split_venue(&state, CTF).await;
    set_split_visible(&state, CTF).await;
    let mut node = split_node_builder(
        address,
        TEST_DEPOSIT_WALLET.to_string(),
        TraderId::from(harness::TRADER_ID),
        0.1,
        CTF,
    )
    .build()
    .unwrap();
    let handle = node.handle();
    let cache = node.kernel().cache.clone();
    let legs = CTF.legs();
    let drive = async {
        wait_until_async(
            || async {
                handle.state() == NodeState::Running
                    && wallet_in_cache(&cache.borrow(), legs).0 == [dec!(2.25); 2]
            },
            DEADLINE,
        )
        .await;
        set_wallet_balances(&state, CTF, [2_255_000; 2], 37_745_000).await;
        wait_for_wallet_reads(&state, 3).await;
        assert_eq!(
            wallet_in_cache(&cache.borrow(), legs),
            ([dec!(2.25); 2], Some(dec!(37.745)))
        );

        state
            .conditional_balances
            .lock()
            .await
            .insert(CTF.tokens[0].to_string(), json!({"balance": "0"}));
        wait_for_wallet_reads(&state, 3).await;
        assert_eq!(wallet_in_cache(&cache.borrow(), legs).0, [dec!(2.25); 2]);

        state
            .conditional_balances
            .lock()
            .await
            .insert(CTF.tokens[0].to_string(), json!({"balance": "1250000"}));
        state
            .positions_response_override
            .lock()
            .await
            .as_mut()
            .unwrap()
            .as_array_mut()
            .unwrap()
            .remove(0);
        wait_until_async(
            || async { wallet_in_cache(&cache.borrow(), legs).0 == [dec!(1.25), dec!(2.25)] },
            DEADLINE,
        )
        .await;

        state
            .conditional_balances
            .lock()
            .await
            .remove(CTF.tokens[0]);
        wait_for_wallet_reads(&state, 3).await;
        assert_eq!(
            wallet_in_cache(&cache.borrow(), legs).0,
            [dec!(1.25), dec!(2.25)]
        );

        // Close leg 0 via explicit zero conditional balance when its Data API row is absent.
        state
            .conditional_balances
            .lock()
            .await
            .insert(CTF.tokens[0].to_string(), json!({"balance": "0"}));
        wait_until_async(
            || async { wallet_in_cache(&cache.borrow(), legs).0 == [Decimal::ZERO, dec!(2.25)] },
            DEADLINE,
        )
        .await;

        // Close leg 1 via explicit zero conditional balance when the Data API is unavailable.
        *state.positions_response_status.lock().await = StatusCode::SERVICE_UNAVAILABLE;
        state
            .conditional_balances
            .lock()
            .await
            .insert(CTF.tokens[1].to_string(), json!({"balance": "0"}));
        wait_until_async(
            || async { wallet_in_cache(&cache.borrow(), legs).0 == [Decimal::ZERO; 2] },
            DEADLINE,
        )
        .await;
        handle.stop();
    };
    run_node_with(&mut node, RUN_TIMEOUT, drive).await;
}

async fn start_split_venue(state: &TestServerState, split_market: SplitMarket) -> SocketAddr {
    *state.balance_response.lock().await = json!({"balance": "40000000"});
    *state.orders_response_override.lock().await = Some(json!({"data": [], "next_cursor": "LTE="}));
    *state.trades_response_override.lock().await = Some(json!({"data": [], "next_cursor": "LTE="}));
    *state.gamma_response.lock().await = Some(json!([split_gamma_market(split_market)]));
    for token in split_market.tokens {
        state
            .conditional_balances
            .lock()
            .await
            .insert(token.into(), json!({"balance": "0"}));
    }
    start_mock_server(state.clone()).await
}

fn split_gamma_market(split_market: SplitMarket) -> Value {
    let mut market = load_json(&format!(
        "gamma_market_protocol_{}.json",
        split_market.version
    ));
    market["conditionId"] = json!(split_market.condition);
    market["outcomes"] = json!(r#"["Yes","No"]"#);
    market["clobTokenIds"] = json!(serde_json::to_string(&split_market.tokens).unwrap());
    if split_market.version == "v2" {
        market["positionIds"] = json!(split_market.tokens);
    }
    market["closed"] = json!(false);
    market
}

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

fn attach_split_observer(
    node: &mut LiveNode,
    account: AccountId,
    legs: [InstrumentId; 2],
) -> Arc<Mutex<Vec<SplitObservation>>> {
    let observations = Arc::new(Mutex::new(Vec::new()));
    node.add_strategy(SplitObserver {
        core: StrategyCore::new(StrategyConfig::default()),
        account,
        legs,
        observations: observations.clone(),
    })
    .unwrap();
    observations
}

async fn assert_duplicate_split_is_idempotent(
    position_client: &PolymarketPositionClient,
    condition: &str,
    submit_gate: &crate::mock_venue::RequestGate,
    nonce: &tokio::sync::Mutex<Value>,
    state: &TestServerState,
) {
    submit_gate.disable();
    *nonce.lock().await = json!({"nonce": "8"});
    // The Relayer may return the transaction ID of a request it already accepted.
    let duplicate = position_client
        .split_position(condition, dec!(2.25))
        .await
        .unwrap();
    assert_eq!(duplicate.transaction_id(), "tx-1");
    wait_for_wallet_reads(state, 2).await;
}

fn split_node_builder(
    address: SocketAddr,
    wallet: String,
    trader_id: TraderId,
    interval: f64,
    market: SplitMarket,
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
        .with_name("PolymarketSplit")
        .add_data_client(None, Box::new(PolymarketDataClientFactory), Box::new(data))
        .unwrap()
        .add_exec_client(
            None,
            Box::new(PolymarketExecutionClientFactory),
            Box::new(execution),
        )
        .unwrap()
}

async fn set_split_visible(state: &TestServerState, market: SplitMarket) {
    set_wallet_balances(state, market, [2_250_000; 2], 37_750_000).await;
}

async fn set_wallet_balances(
    state: &TestServerState,
    market: SplitMarket,
    positions: [u64; 2],
    collateral: u64,
) {
    set_wallet_balances_with_prices(state, market, positions, ["0.5", "0.5"], collateral).await;
}

async fn set_wallet_balances_with_prices(
    state: &TestServerState,
    market: SplitMarket,
    positions: [u64; 2],
    avg_prices: [&str; 2],
    collateral: u64,
) {
    for (token, raw) in market.tokens.into_iter().zip(positions) {
        state
            .conditional_balances
            .lock()
            .await
            .insert(token.into(), json!({"balance": raw.to_string()}));
    }
    *state.balance_response.lock().await = json!({"balance": collateral.to_string()});
    let rows = market
        .tokens
        .into_iter()
        .zip(positions)
        .zip(avg_prices)
        .filter(|((_, raw), _)| *raw != 0)
        .map(|((token, raw), avg_price)| {
            json!({
                "condition_id": market.condition,
                "token_id": token,
                "current_size": Decimal::from_i128_with_scale(i128::from(raw), 6).to_string(),
                "avg_price": avg_price,
            })
        })
        .collect::<Vec<_>>();
    *state.positions_response_override.lock().await = Some(json!(rows));
}

async fn publish_clob_buy(
    state: &TestServerState,
    wallet: &str,
    trade_id: TradeId,
    match_time: u64,
) {
    let mut trade = load_json("http_trade_report.json");
    let match_time = match_time.to_string();
    trade["id"] = json!(trade_id.to_string());
    trade["market"] = json!(CONDITION_ID);
    trade["asset_id"] = json!(CTF.tokens[0]);
    trade["maker_address"] = json!(wallet);
    trade["size"] = json!("1.0000");
    trade["match_time"] = json!(match_time);
    trade["last_update"] = json!(match_time);
    trade["maker_orders"] = json!([]);
    *state.trades_response_override.lock().await =
        Some(json!({"data": [trade], "next_cursor": "LTE="}));
}

fn filled_leg_ids(cache: &Cache, leg: InstrumentId) -> Vec<TradeId> {
    let account = AccountId::from(harness::ACCOUNT_ID);
    cache
        .positions_open(None, Some(&leg), None, Some(&account), None)
        .into_iter()
        .flat_map(|position| position.trade_ids())
        .collect()
}

fn wallet_in_cache(cache: &Cache, legs: [InstrumentId; 2]) -> ([Decimal; 2], Option<Decimal>) {
    let account = AccountId::from(harness::ACCOUNT_ID);
    let legs = legs.map(|leg| {
        cache
            .positions_open(None, Some(&leg), None, Some(&account), None)
            .iter()
            .map(|position| position.signed_decimal_qty())
            .sum()
    });
    let total = cache.account(&account).and_then(|account| {
        account
            .balance(None)
            .map(|balance| balance.total.as_decimal())
    });
    (legs, total)
}
