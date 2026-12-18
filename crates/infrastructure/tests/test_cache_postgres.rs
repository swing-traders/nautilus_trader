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

use nautilus_common::cache::{Cache, database::CacheDatabaseAdapter};

#[must_use]
pub fn get_cache(cache_database: Option<Box<dyn CacheDatabaseAdapter>>) -> Cache {
    Cache::new(None, cache_database)
}

#[cfg(test)]
#[cfg(feature = "postgres")]
#[cfg(target_os = "linux")] // Databases only tested and supported on Linux
mod serial_tests {
    use std::time::Duration;

    use ahash::AHashMap;
    use bytes::Bytes;
    use futures::FutureExt;
    use nautilus_common::{cache::database::CacheDatabaseAdapter, testing::wait_until_async};
    use nautilus_core::UUID4;
    use nautilus_infrastructure::sql::{
        cache::{PostgresCacheDatabase, get_pg_cache_database},
        queries::DatabaseQueries,
    };
    use nautilus_model::{
        accounts::AccountAny,
        enums::{CurrencyType, OrderSide, OrderType},
        events::{
            OrderEventAny,
            order::spec::{OrderCancelRejectedSpec, OrderModifyRejectedSpec},
        },
        identifiers::{
            AccountId, ClientId, ClientOrderId, ComponentId, InstrumentId, PositionId, StrategyId,
            TradeId, TraderId, VenueOrderId,
        },
        instruments::{
            Instrument, InstrumentAny,
            stubs::{crypto_perpetual_ethusdt, currency_pair_ethusdt},
        },
        orders::{Order, builder::OrderTestBuilder, stubs::TestOrderEventStubs},
        position::Position,
        types::{Currency, Quantity},
    };
    use ustr::Ustr;

    use crate::get_cache;

    async fn get_test_pg_cache_database() -> anyhow::Result<PostgresCacheDatabase> {
        match tokio::time::timeout(
            Duration::from_secs(2),
            get_pg_cache_database(TraderId::from("TESTER-000")),
        )
        .await
        {
            Ok(result) => result.map_err(|e| {
                anyhow::anyhow!("A running PostgreSQL service is required for this test: {e}")
            }),
            Err(e) => Err(anyhow::anyhow!(
                "A running PostgreSQL service is required for this test: connection timed out: \
                 {e}"
            )),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_cache_instruments() {
        let mut database = get_test_pg_cache_database().await.unwrap();
        let mut cache = get_cache(Some(Box::new(get_test_pg_cache_database().await.unwrap())));

        let eth = Currency::new("ETH", 2, 0, "ETH", CurrencyType::Crypto);
        let usdt = Currency::new("USDT", 2, 0, "USDT", CurrencyType::Crypto);
        let crypto_perpetual = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt());

        // Insert into database and wait
        database.add_currency(&eth).unwrap();
        database.add_currency(&usdt).unwrap();
        database.add_instrument(&crypto_perpetual).unwrap();
        wait_until_async(
            || async {
                let currencies = database.load_currencies().await.unwrap();
                let instruments = database.load_instruments().await.unwrap();
                currencies.len() >= 2 && !instruments.is_empty()
            },
            Duration::from_secs(3),
        )
        .await;

        // Load instruments and build indexes
        cache.cache_instruments().await.unwrap();
        cache.build_index();

        let cached_instrument_ids = cache.instrument_ids(None);
        assert_eq!(cached_instrument_ids.len(), 1);
        assert_eq!(cached_instrument_ids, vec![&crypto_perpetual.id()]);
        let target_instrument = cache.instrument(&crypto_perpetual.id());
        assert_eq!(target_instrument.unwrap(), &crypto_perpetual);

        database.flush().unwrap();
        database.close().unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_cache_orders() {
        let mut database = get_test_pg_cache_database().await.unwrap();
        let mut cache = get_cache(Some(Box::new(get_test_pg_cache_database().await.unwrap())));

        let instrument = currency_pair_ethusdt();
        let market_order = OrderTestBuilder::new(OrderType::Market)
            .trader_id(database.trader_id)
            .instrument_id(instrument.id())
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.0"))
            .client_order_id(ClientOrderId::new("O-19700101-0000-001-001-1"))
            .build();

        // Add foreign key dependencies: instrument and currencies
        database
            .add_currency(&instrument.base_currency().unwrap())
            .unwrap();
        database.add_currency(&instrument.quote_currency()).unwrap();
        database
            .add_instrument(&InstrumentAny::CurrencyPair(instrument))
            .unwrap();

        // Insert into database and wait
        database.add_order(&market_order, None).unwrap();
        wait_until_async(
            || async {
                let order = database
                    .load_order(&market_order.client_order_id())
                    .await
                    .unwrap();
                order.is_some()
            },
            Duration::from_secs(3),
        )
        .await;

        // Load orders and build indexes
        cache.cache_orders().await.unwrap();
        cache.build_index();

        let cached_order_ids = cache.client_order_ids(None, None, None, None);
        assert_eq!(cached_order_ids.len(), 1);
        let target_order = cache.order(&market_order.client_order_id());
        assert_eq!(&*target_order.unwrap(), &market_order);

        database.flush().unwrap();
        database.close().unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_restart_recovery_restores_order_indexes() {
        let mut database = get_test_pg_cache_database().await.unwrap();
        let mut cache = get_cache(Some(Box::new(get_test_pg_cache_database().await.unwrap())));

        let instrument = currency_pair_ethusdt();
        let client_id = ClientId::new("TEST");
        let position_id = PositionId::new("P-19700101-0000-001-001-1");
        let order_1 = OrderTestBuilder::new(OrderType::Market)
            .trader_id(database.trader_id)
            .instrument_id(instrument.id())
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.0"))
            .client_order_id(ClientOrderId::new("O-19700101-0000-001-001-1"))
            .build();
        let order_2 = OrderTestBuilder::new(OrderType::Market)
            .trader_id(database.trader_id)
            .instrument_id(instrument.id())
            .side(OrderSide::Sell)
            .quantity(Quantity::from("1.0"))
            .client_order_id(ClientOrderId::new("O-19700101-0000-001-001-2"))
            .build();

        // Add foreign key dependencies: instrument and currencies
        database
            .add_currency(&instrument.base_currency().unwrap())
            .unwrap();
        database.add_currency(&instrument.quote_currency()).unwrap();
        database
            .add_instrument(&InstrumentAny::CurrencyPair(instrument))
            .unwrap();

        // Insert into database and wait
        database.add_order(&order_1, Some(client_id)).unwrap();
        database.add_order(&order_2, None).unwrap();
        database
            .index_order_position(order_1.client_order_id(), position_id)
            .unwrap();
        wait_until_async(
            || async {
                database
                    .load_order(&order_1.client_order_id())
                    .await
                    .unwrap()
                    .is_some()
                    && database
                        .load_order(&order_2.client_order_id())
                        .await
                        .unwrap()
                        .is_some()
                    && !database.load_index_order_position().unwrap().is_empty()
            },
            Duration::from_secs(3),
        )
        .await;

        // Load orders and indexes into a fresh cache (restart simulation)
        cache.cache_orders().await.unwrap();
        cache.build_index();

        assert_eq!(
            cache.position_id(&order_1.client_order_id()),
            Some(&position_id)
        );
        assert_eq!(
            cache.client_id(&order_1.client_order_id()),
            Some(&client_id)
        );
        assert!(cache.position_id(&order_2.client_order_id()).is_none());
        assert!(cache.client_id(&order_2.client_order_id()).is_none());

        database.flush().unwrap();
        database.close().unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_restart_recovery_restores_positions() {
        let mut database = get_test_pg_cache_database().await.unwrap();
        let mut cache = get_cache(Some(Box::new(get_test_pg_cache_database().await.unwrap())));

        let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt());
        database
            .add_currency(&instrument.base_currency().unwrap())
            .unwrap();
        database.add_currency(&instrument.quote_currency()).unwrap();
        database.add_instrument(&instrument).unwrap();

        let open_order = OrderTestBuilder::new(OrderType::Market)
            .trader_id(database.trader_id)
            .instrument_id(instrument.id())
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.0"))
            .client_order_id(ClientOrderId::new("O-PG-CACHE-POSITION-001"))
            .build();
        let close_order = OrderTestBuilder::new(OrderType::Market)
            .trader_id(database.trader_id)
            .instrument_id(instrument.id())
            .side(OrderSide::Sell)
            .quantity(Quantity::from("1.0"))
            .client_order_id(ClientOrderId::new("O-PG-CACHE-POSITION-002"))
            .build();
        let position_id = PositionId::new("P-PG-CACHE-POSITION");

        let OrderEventAny::Filled(open_fill) = TestOrderEventStubs::filled(
            &open_order,
            &instrument,
            Some(TradeId::new("E-PG-CACHE-POSITION-001")),
            Some(position_id),
            None,
            None,
            None,
            None,
            None,
            None,
        ) else {
            unreachable!();
        };
        let mut position = Position::new(&instrument, open_fill);
        database.add_position(&position).unwrap();

        let OrderEventAny::Filled(close_fill) = TestOrderEventStubs::filled(
            &close_order,
            &instrument,
            Some(TradeId::new("E-PG-CACHE-POSITION-002")),
            Some(position.id),
            None,
            None,
            None,
            None,
            None,
            None,
        ) else {
            unreachable!();
        };
        position.apply(&close_fill);
        database.update_position(&position).unwrap();

        wait_until_async(
            || async {
                database
                    .load_position(&position.id)
                    .await
                    .unwrap()
                    .is_some_and(|loaded| loaded.events == position.events)
            },
            Duration::from_secs(3),
        )
        .await;

        cache.cache_positions().await.unwrap();
        cache.build_index();

        let cached_position = cache.position(&position.id).unwrap();
        assert_eq!(
            cached_position.events.as_slice(),
            position.events.as_slice()
        );
        assert_eq!(cached_position.quantity, position.quantity);

        database.flush().unwrap();
        database.close().unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_cache_accounts() {
        let mut database = get_test_pg_cache_database().await.unwrap();
        let mut cache = get_cache(Some(Box::new(get_test_pg_cache_database().await.unwrap())));

        let account = AccountAny::default();
        let last_event = account.last_event().unwrap();
        if let Some(base_currency) = &last_event.base_currency {
            database.add_currency(base_currency).unwrap();
        }

        // Insert into database and wait
        database.add_account(&account).unwrap();
        wait_until_async(
            || async {
                let account = database.load_account(&account.id()).await.unwrap();
                account.is_some()
            },
            Duration::from_secs(3),
        )
        .await;

        // Load accounts and build indexes
        cache.cache_accounts().await.unwrap();
        cache.build_index();

        let cached_accounts = cache.accounts(&account.id());
        assert_eq!(cached_accounts.len(), 1);
        let target_account_for_venue = cache.account_for_venue(&account.id().get_issuer());
        assert_eq!(*target_account_for_venue.unwrap(), account);

        database.flush().unwrap();
        database.close().unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_load_all_and_unsupported_loads_return_results() {
        let mut database = get_test_pg_cache_database().await.unwrap();
        database.flush().unwrap();

        let loaded = database.load_all().await.unwrap();
        let synthetic_result = database
            .load_synthetic(&InstrumentId::from("SYNTHETIC.SYNTH"))
            .await;
        let actor_result = database.load_actor(&ComponentId::from("ACTOR-001"));
        let strategy_result = database.load_strategy(&StrategyId::from("STRATEGY-001"));
        let state = AHashMap::from([("state".to_string(), Bytes::from_static(b"value"))]);
        let actor_update_result = database.update_actor(&ComponentId::from("ACTOR-001"), &state);
        let strategy_update_result =
            database.update_strategy(&StrategyId::from("STRATEGY-001"), &state);

        assert!(loaded.synthetics.is_empty());
        assert!(synthetic_result.is_err());
        assert_eq!(
            actor_result.unwrap_err().to_string(),
            "load_actor not implemented for PostgreSQL cache adapter: ACTOR-001"
        );
        assert_eq!(
            strategy_result.unwrap_err().to_string(),
            "load_strategy not implemented for PostgreSQL cache adapter: STRATEGY-001"
        );
        assert_eq!(
            actor_update_result.unwrap_err().to_string(),
            "update_actor not implemented for PostgreSQL cache adapter: ACTOR-001"
        );
        assert_eq!(
            strategy_update_result.unwrap_err().to_string(),
            "update_strategy not implemented for PostgreSQL cache adapter: STRATEGY-001"
        );

        database.close().unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_failed_async_position_load_returns_error() {
        let mut database = get_test_pg_cache_database().await.unwrap();
        database.pool.close().await;

        let result = database.load_positions().await;

        assert!(result.is_err());

        database.close().unwrap();
    }

    // Test inserting and loading OrderCancelRejected events from PostgreSQL.
    //
    // This test verifies that order cancel rejection events can be persisted to and
    // retrieved from the PostgreSQL cache. Currently on hold pending schema updates.
    //
    // TODO: Complete database schema with proper foreign key constraints:
    // - Add FK constraint from order_events to orders table
    // - Add FK constraint to instruments table for instrument_id
    // - Add FK constraint to accounts table for account_id
    // - Verify referential integrity with comprehensive integration tests
    //
    // Related: Database schema migration for cache persistence layer
    #[ignore = "Waiting on PostgreSQL schema completion - needs FK constraints"]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_order_cancel_rejected_insert_and_load() {
        let db = get_test_pg_cache_database().await.expect("connect db");
        let pool = &db.pool;

        let client_id_str = UUID4::new().to_string();
        let client_order_id = ClientOrderId::from(client_id_str.as_str());

        let strategy_id = StrategyId::from("S-1");
        let instrument_id = InstrumentId::from("INSTRUMENT.VENUE");
        let reason = Ustr::from("TEST_REJECT");
        let venue_order_id = Some(VenueOrderId::from("V1"));
        let account_id = Some(AccountId::from("A-1"));

        let event = OrderCancelRejectedSpec::builder()
            .strategy_id(strategy_id)
            .instrument_id(instrument_id)
            .client_order_id(client_order_id)
            .reason(reason)
            .maybe_venue_order_id(venue_order_id)
            .maybe_account_id(account_id)
            .build();

        let trader_id = event.trader_id;

        // Insert into database
        DatabaseQueries::add_order_event(pool, &trader_id, Box::new(event), None)
            .await
            .unwrap();

        // Load back events
        let events = DatabaseQueries::load_order_events(pool, &trader_id, &client_order_id)
            .await
            .unwrap();

        assert_eq!(events.len(), 1);
        match &events[0] {
            OrderEventAny::CancelRejected(e) => {
                assert_eq!(e.client_order_id, client_order_id);
                assert_eq!(e.reason, reason);
            }
            other => panic!("Expected OrderCancelRejected, was {other:?}"),
        }
    }

    // Test inserting and loading OrderModifyRejected events from PostgreSQL.
    //
    // This test verifies that order modification rejection events can be persisted to and
    // retrieved from the PostgreSQL cache. Currently on hold pending schema updates.
    //
    // TODO: Complete database schema with proper foreign key constraints:
    // - Add FK constraint from order_events to orders table
    // - Add FK constraint to instruments table for instrument_id
    // - Add FK constraint to accounts table for account_id
    // - Verify referential integrity with comprehensive integration tests
    //
    // Related: Database schema migration for cache persistence layer
    #[ignore = "Waiting on PostgreSQL schema completion - needs FK constraints"]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_order_modify_rejected_insert_and_load() {
        let db = get_test_pg_cache_database().await.expect("connect db");
        let pool = &db.pool;

        let client_id_str = UUID4::new().to_string();
        let client_order_id = ClientOrderId::from(client_id_str.as_str());

        let trader_id = TraderId::from("TRADER-002");
        let strategy_id = StrategyId::from("S-2");
        let instrument_id = InstrumentId::from("INSTRUMENT.VENUE");
        let reason = Ustr::from("TEST_MOD_REJECT");
        let venue_order_id = Some(VenueOrderId::from("V2"));
        let account_id = Some(AccountId::from("A-2"));

        let event = OrderModifyRejectedSpec::builder()
            .trader_id(trader_id)
            .strategy_id(strategy_id)
            .instrument_id(instrument_id)
            .client_order_id(client_order_id)
            .reason(reason)
            .reconciliation(true)
            .maybe_venue_order_id(venue_order_id)
            .maybe_account_id(account_id)
            .build();

        DatabaseQueries::add_order_event(pool, &trader_id, Box::new(event), None)
            .await
            .unwrap();

        let events = DatabaseQueries::load_order_events(pool, &trader_id, &client_order_id)
            .await
            .unwrap();

        assert_eq!(events.len(), 1);
        match &events[0] {
            OrderEventAny::ModifyRejected(e) => {
                assert_eq!(e.client_order_id, client_order_id);
                assert_eq!(e.reason, reason);
            }
            other => panic!("Expected OrderModifyRejected, was {other:?}"),
        }
    }

    /// Tests that data is flushed immediately with the current hardcoded `buffer_interval=0`.
    /// When `buffer_interval` is exposed via config, this test validates the zero-interval path.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_buffer_flushes_immediately() {
        let mut database = get_test_pg_cache_database().await.unwrap();

        let eth = Currency::new("ETH", 2, 0, "ETH", CurrencyType::Crypto);
        let eth_key = Ustr::from("ETH");

        database.add_currency(&eth).unwrap();

        wait_until_async(
            || async {
                let currencies = database.load_currencies().await.unwrap();
                currencies.contains_key(&eth_key)
            },
            Duration::from_secs(2),
        )
        .await;

        let currencies = database.load_currencies().await.unwrap();
        assert!(
            currencies.contains_key(&eth_key),
            "Currency should be flushed immediately"
        );

        database.flush().unwrap();
        database.close().unwrap();
    }

    /// Tests that pending buffered data is drained when close is called.
    /// With `buffer_interval=0` the buffer is typically empty, but this validates the code path.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_buffer_drains_on_close() {
        let mut database = get_test_pg_cache_database().await.unwrap();

        let usdt = Currency::new("USDT", 2, 0, "USDT", CurrencyType::Crypto);
        let usdt_key = Ustr::from("USDT");

        database.add_currency(&usdt).unwrap();
        database.close().unwrap();

        // Reconnect to verify data was persisted
        let mut database = get_test_pg_cache_database().await.unwrap();
        let currencies = database.load_currencies().await.unwrap();

        assert!(
            currencies.contains_key(&usdt_key),
            "Currency should be persisted after close"
        );

        database.flush().unwrap();
        database.close().unwrap();
    }

    async fn single_maintenance_connection() -> sqlx::PgPool {
        use nautilus_infrastructure::sql::pg::get_postgres_connect_options;
        sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect_with(get_postgres_connect_options(None, None, None, None, None).into())
            .await
            .unwrap()
    }

    async fn wait_for_blocked_flush<F: std::future::Future<Output = anyhow::Result<u64>>>(
        control: &sqlx::PgPool,
        process_id: i32,
        statement: &str,
        operation: &mut std::pin::Pin<Box<F>>,
    ) {
        let observed = wait_until_async(
            || async {
                sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1 AND query=$2 AND state='active' AND wait_event_type='Lock')")
                .bind(process_id).bind(statement).fetch_one(control).await.unwrap()
            },
            Duration::from_secs(5),
        );
        tokio::select! {
            biased;
            () = observed => {},
            result = operation => panic!("flush returned before blocking at {statement}: {result:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_trader_flush_timeout_discards_blocked_transaction_and_preserves_rows() {
        let mut database = get_test_pg_cache_database().await.unwrap();
        database.flush().unwrap();
        let control = &database.pool;
        sqlx::query("INSERT INTO general VALUES ('A-001','same',decode('00ff','hex')),('B-001','same',decode('ff00','hex'))").execute(control).await.unwrap();
        let mut lock = control.begin().await.unwrap();
        sqlx::query("SELECT value FROM general WHERE trader_id='A-001' FOR UPDATE")
            .fetch_one(&mut *lock)
            .await
            .unwrap();
        let pool = single_maintenance_connection().await;
        let process_id: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&pool)
            .await
            .unwrap();
        let owner = TraderId::from("A-001");
        let mut operation = Box::pin(DatabaseQueries::flush_trader(&pool, &owner));
        wait_for_blocked_flush(
            control,
            process_id,
            "DELETE FROM public.\"general\" WHERE trader_id=$1",
            &mut operation,
        )
        .await;
        drop(operation);
        wait_until_async(|| async { pool.size() == 0 }, Duration::from_secs(5)).await;
        lock.rollback().await.unwrap();
        let values: Vec<Vec<u8>> =
            sqlx::query_scalar("SELECT value FROM general ORDER BY trader_id")
                .fetch_all(control)
                .await
                .unwrap();
        assert_eq!(values, vec![vec![0, 255], vec![255, 0]]);
        assert_eq!(
            DatabaseQueries::flush_trader(&pool, &owner).await.unwrap(),
            1
        );
        pool.close().await;
        database.flush().unwrap();
        database.close().unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_trader_flush_failed_rollback_discards_the_terminated_connection() {
        let mut database = get_test_pg_cache_database().await.unwrap();
        database.flush().unwrap();
        let control = &database.pool;
        sqlx::query("INSERT INTO general VALUES ('A-001','same',decode('00ff','hex')),('B-001','same',decode('ff00','hex'))").execute(control).await.unwrap();
        let outcome = std::panic::AssertUnwindSafe(async {
            sqlx::query("CREATE FUNCTION terminate_trader_delete() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN OLD; END $$").execute(control).await.unwrap();
            sqlx::query("CREATE TRIGGER terminate_trader_delete BEFORE DELETE ON general FOR EACH ROW EXECUTE FUNCTION terminate_trader_delete()").execute(control).await.unwrap();
            let pool = single_maintenance_connection().await;
            let owner = TraderId::from("A-001");
            let error = tokio::time::timeout(
                Duration::from_secs(5),
                DatabaseQueries::flush_trader(&pool, &owner),
            )
            .await
            .unwrap()
            .unwrap_err()
            .to_string();
            assert!(error.contains("rollback failed"), "{error}");
            wait_until_async(|| async { pool.size() == 0 }, Duration::from_secs(5)).await;
            assert_eq!(pool.num_idle(), 0);
            (pool, owner)
        })
        .catch_unwind()
        .await;
        sqlx::query("DROP TRIGGER IF EXISTS terminate_trader_delete ON general")
            .execute(control)
            .await
            .unwrap();
        sqlx::query("DROP FUNCTION IF EXISTS terminate_trader_delete()")
            .execute(control)
            .await
            .unwrap();
        let (pool, owner) = match outcome {
            Ok(pool) => pool,
            Err(panic) => std::panic::resume_unwind(panic),
        };
        let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM general")
            .fetch_one(control)
            .await
            .unwrap();
        assert_eq!(remaining, 2);
        assert_eq!(
            DatabaseQueries::flush_trader(&pool, &owner).await.unwrap(),
            1
        );
        pool.close().await;
        database.flush().unwrap();
        database.close().unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_trader_flush_unobserved_commit_discards_connection_without_inventing_outcome() {
        let mut database = get_test_pg_cache_database().await.unwrap();
        database.flush().unwrap();
        let control = &database.pool;
        sqlx::query("INSERT INTO trader(id) VALUES ('A-001'),('B-001')")
            .execute(control)
            .await
            .unwrap();
        sqlx::query("INSERT INTO general VALUES ('A-001','same',decode('00ff','hex')),('B-001','same',decode('ff00','hex'))").execute(control).await.unwrap();
        let outcome = std::panic::AssertUnwindSafe(async {
            let mut gate = control.acquire().await.unwrap();
            gate.close_on_drop();
            sqlx::query("SELECT pg_advisory_lock(474747)")
                .execute(&mut *gate)
                .await
                .unwrap();
            sqlx::query("CREATE FUNCTION wait_for_trader_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(474747); RETURN OLD; END $$").execute(control).await.unwrap();
            sqlx::query("CREATE CONSTRAINT TRIGGER wait_for_trader_commit AFTER DELETE ON trader DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION wait_for_trader_commit()").execute(control).await.unwrap();
            let pool = single_maintenance_connection().await;
            let process_id: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&pool)
                .await
                .unwrap();
            let owner = TraderId::from("A-001");
            let mut operation = Box::pin(DatabaseQueries::flush_trader(&pool, &owner));
            wait_for_blocked_flush(control, process_id, "COMMIT", &mut operation).await;
            drop(operation);
            wait_until_async(|| async { pool.size() == 0 }, Duration::from_secs(5)).await;
            sqlx::query("SELECT pg_advisory_unlock(474747)")
                .execute(&mut *gate)
                .await
                .unwrap();
            drop(gate);
            wait_until_async(
                || async {
                    !sqlx::query_scalar::<_, bool>(
                        "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1)",
                    )
                    .bind(process_id)
                    .fetch_one(control)
                    .await
                    .unwrap()
                },
                Duration::from_secs(5),
            )
            .await;
            let a: (i64,i64) = sqlx::query_as("SELECT (SELECT count(*) FROM general WHERE trader_id='A-001'),(SELECT count(*) FROM trader WHERE id='A-001')").fetch_one(control).await.unwrap();
            assert!(a == (0, 0) || a == (1, 1), "partial transaction: {a:?}");
            let b: (i64,i64) = sqlx::query_as("SELECT (SELECT count(*) FROM general WHERE trader_id='B-001'),(SELECT count(*) FROM trader WHERE id='B-001')").fetch_one(control).await.unwrap();
            assert_eq!(b, (1, 1));
            (pool, owner)
        })
        .catch_unwind()
        .await;
        sqlx::query("DROP TRIGGER IF EXISTS wait_for_trader_commit ON trader")
            .execute(control)
            .await
            .unwrap();
        sqlx::query("DROP FUNCTION IF EXISTS wait_for_trader_commit()")
            .execute(control)
            .await
            .unwrap();
        let (pool, owner) = match outcome {
            Ok(pool) => pool,
            Err(panic) => std::panic::resume_unwind(panic),
        };
        assert!(DatabaseQueries::flush_trader(&pool, &owner).await.unwrap() <= 2);
        pool.close().await;
        database.flush().unwrap();
        database.close().unwrap();
    }
}
