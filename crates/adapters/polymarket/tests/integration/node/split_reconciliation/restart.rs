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

use nautilus_common::cache::{CacheConfig, database::CacheDatabaseFactory};
use nautilus_core::UUID4;
use nautilus_infrastructure::{redis::cache::RedisCacheConfig, sql::cache::PostgresCacheConfig};
use nautilus_model::{
    accounts::{AccountAny, CashAccount},
    enums::OmsType,
    types::{AccountBalance, Currency, Money},
};

use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Persisted {
    Complete,
    Collateral,
    OneLeg,
    BeforeIncrease,
    OrderInitialization,
    BeforeSplit,
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Redis and a Postgres database with the Nautilus schema"]
async fn split_persistence_restart(
    #[values("redis", "postgres")] backend: &str,
    #[values(
        Persisted::Complete,
        Persisted::Collateral,
        Persisted::OneLeg,
        Persisted::BeforeIncrease,
        Persisted::OrderInitialization
    )]
    persisted: Persisted,
) {
    run_split_persistence_restart(backend, persisted).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Redis with the Nautilus schema"]
async fn split_persistence_restart_before_split_releases_registry() {
    run_split_persistence_restart("redis", Persisted::BeforeSplit).await;
}

async fn run_split_persistence_restart(backend: &str, persisted: Persisted) {
    let factory: Box<dyn CacheDatabaseFactory> = match backend {
        "redis" => Box::new(RedisCacheConfig {
            host: Some("127.0.0.1".to_string()),
            port: Some(
                std::env::var("NAUTILUS_TEST_REDIS_PORT")
                    .map_or(6379, |port| port.parse().unwrap()),
            ),
            number_of_retries: 0,
            ..Default::default()
        }),
        "postgres" => Box::new(PostgresCacheConfig::default()),
        _ => unreachable!(),
    };
    let state = TestServerState::default();
    let address = start_split_venue(&state, CTF).await;
    let trader = TraderId::from(format!("SPLIT-{}", UUID4::new()));
    let relayer = split_test_client(
        CTF.condition,
        CTF.tokens,
        CTF.version,
        json!({"state": "STATE_NEW", "transaction_id": "tx-1"}),
        None,
    )
    .await;
    let wallet = relayer.wallet.clone();
    let poll_gate = relayer.poll_gate.clone();
    let account_id = AccountId::from(harness::ACCOUNT_ID);
    let before_increase = persisted == Persisted::BeforeIncrease;
    let expected = if before_increase {
        ([dec!(3.25), dec!(2.25)], Some(dec!(37.75)))
    } else {
        ([dec!(2.25); 2], Some(dec!(37.75)))
    };

    if before_increase {
        set_wallet_balances(&state, CTF, [1_000_000, 0], 40_000_000).await;
    } else if persisted != Persisted::BeforeSplit {
        set_split_visible(&state, CTF).await;
    }
    let mut previous = split_node_builder(address, wallet.clone(), trader, 0.1, CTF)
        .build()
        .unwrap();
    let handle = previous.handle();
    let cache = previous.kernel().cache.clone();
    let drive = async {
        wait_until_async(|| async { handle.state() == NodeState::Running }, DEADLINE).await;

        if persisted == Persisted::BeforeSplit {
            let client = relayer
                .client
                .bind_position_reconciliation(account_id)
                .unwrap();
            poll_gate.enable();
            let transaction = client
                .split_position(CTF.condition, dec!(2.25))
                .await
                .unwrap();
            assert_eq!(transaction.transaction_id(), "tx-1");
            assert_eq!(relayer.submit_count.load(Ordering::Acquire), 1);
            wait_until_async(|| async { poll_gate.started() == 1 }, DEADLINE).await;
            assert_eq!(
                wallet_in_cache(&cache.borrow(), CTF.legs()),
                ([Decimal::ZERO; 2], Some(dec!(40)))
            );
        } else {
            let before_restart = if before_increase {
                ([Decimal::ONE, Decimal::ZERO], Some(dec!(40)))
            } else {
                expected
            };
            wait_until_async(
                || async { wallet_in_cache(&cache.borrow(), CTF.legs()) == before_restart },
                DEADLINE,
            )
            .await;
        }
        handle.stop();
    };
    run_node_with(&mut previous, RUN_TIMEOUT, drive).await;

    let mut database = factory
        .create(trader, UUID4::new(), CacheConfig::default())
        .await
        .unwrap();
    let legs = CTF.legs();
    let mut saved_trade_ids = None;
    database.add_currency(&Currency::pUSD()).unwrap();
    {
        let cache = cache.borrow();

        for leg in legs {
            database
                .add_instrument(cache.instrument(&leg).unwrap())
                .unwrap();
        }
        let mut account = cache.account(&account_id).unwrap().cloned();

        if !matches!(persisted, Persisted::Complete | Persisted::Collateral) {
            let total = Money::from("40 pUSD");
            let mut initial = account.last_event().unwrap();
            initial.balances = vec![AccountBalance::new(
                total,
                Money::zero(total.currency),
                total,
            )];
            account = AccountAny::Cash(CashAccount::new(initial, true, false));
        }
        database.add_account(&account).unwrap();

        for (index, leg) in legs.iter().enumerate() {
            if persisted == Persisted::Complete
                || (index == 0
                    && matches!(persisted, Persisted::OneLeg | Persisted::BeforeIncrease))
            {
                let positions =
                    cache.positions_open(None, Some(leg), None, Some(&account_id), None);
                let position = &positions[0];
                database
                    .add_position_with_oms(position, OmsType::Netting)
                    .unwrap();

                if index == 0 {
                    saved_trade_ids = Some(position.trade_ids());
                }
            }

            if persisted == Persisted::Complete
                || (index == 0 && persisted == Persisted::OrderInitialization)
            {
                let orders = cache.orders(None, Some(leg), None, None, None);
                assert_eq!(orders.len(), 1);
                let order = &orders[0];
                database
                    .add_order(order, Some(ClientId::from(POLYMARKET)))
                    .unwrap();

                if persisted == Persisted::Complete {
                    for event in order.events_ref().iter().skip(1) {
                        database.update_order(event).unwrap();
                    }
                }
            }
        }
    }
    database.close().unwrap();
    previous.dispose();
    drop(previous);

    if before_increase {
        set_wallet_balances_with_prices(
            &state,
            CTF,
            [3_250_000, 2_250_000],
            ["0", "0.5"],
            37_750_000,
        )
        .await;
    }

    let mut restarted = split_node_builder(address, wallet, trader, 0.1, CTF)
        .with_cache_database_factory(factory)
        .build()
        .unwrap();
    poll_gate.disable();
    poll_gate.release();
    let handle = restarted.handle();
    let cache = restarted.kernel().cache.clone();
    let settle = async {
        wait_until_async(|| async { handle.state() == NodeState::Running }, DEADLINE).await;

        if persisted == Persisted::BeforeSplit {
            assert_eq!(
                wallet_in_cache(&cache.borrow(), CTF.legs()),
                ([Decimal::ZERO; 2], Some(dec!(40)))
            );
            set_split_visible(&state, CTF).await;
        }

        if before_increase {
            wait_for_wallet_reads(&state, 3).await;
            assert_eq!(
                wallet_in_cache(&cache.borrow(), legs),
                ([Decimal::ONE, dec!(2.25)], Some(dec!(37.75)))
            );
            set_wallet_balances_with_prices(
                &state,
                CTF,
                [3_250_000, 2_250_000],
                ["0.59", "0.5"],
                37_750_000,
            )
            .await;
        }
        wait_until_async(
            || async { wallet_in_cache(&cache.borrow(), CTF.legs()) == expected },
            DEADLINE,
        )
        .await;
        wait_for_wallet_reads(&state, 2).await;
        handle.stop();
    };
    run_node_with(&mut restarted, RUN_TIMEOUT, settle).await;

    {
        let cache = cache.borrow();
        assert_eq!(wallet_in_cache(&cache, CTF.legs()), expected);
        for (index, leg) in legs.iter().enumerate() {
            let positions = cache.positions_open(None, Some(leg), None, Some(&account_id), None);
            assert_eq!(positions.len(), 1);
            let trades = positions[0].trade_ids();
            assert_eq!(trades.len(), 1 + usize::from(index == 0 && before_increase));
            if index == 0
                && let Some(saved) = &saved_trade_ids
            {
                if before_increase {
                    assert_eq!(positions[0].avg_px_open, dec!(0.59));
                    assert!(saved.iter().all(|trade_id| trades.contains(trade_id)));
                } else {
                    assert_eq!(&trades, saved);
                }
            }
            let applied_orders = cache
                .orders(None, Some(leg), None, None, None)
                .into_iter()
                .filter(|order| !order.filled_qty().is_zero())
                .count();
            assert_eq!(
                applied_orders,
                usize::from(index != 0 || persisted != Persisted::OneLeg)
            );
        }
    }
    restarted.dispose();
}
