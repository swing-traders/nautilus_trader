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

use std::{collections::VecDeque, fmt::Debug, ops::ControlFlow, pin::Pin, time::Duration};

use ahash::AHashMap;
use bytes::Bytes;
use nautilus_common::{
    cache::{
        CacheConfig,
        database::{CacheDatabaseAdapter, CacheDatabaseFactory, CacheMap},
    },
    live::get_runtime,
    logging::{log_task_awaiting, log_task_started, log_task_stopped},
    signal::Signal,
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    accounts::AccountAny,
    data::{Bar, CustomData, DataType, FundingRateUpdate, QuoteTick, TradeTick},
    events::{
        AccountState, OrderEventAny, OrderFilled, OrderInitialized, OrderSnapshot,
        position::snapshot::PositionSnapshot,
    },
    identifiers::{
        AccountId, ClientId, ClientOrderId, ComponentId, InstrumentId, PositionId, StrategyId,
        TraderId, VenueOrderId,
    },
    instruments::{Instrument, InstrumentAny, SyntheticInstrument},
    orderbook::OrderBook,
    orders::{Order, OrderAny},
    position::Position,
    types::{Currency, Money},
};
use serde::{Deserialize, Serialize};
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions, PgSslMode},
};
use tokio::{time::Instant, try_join};
use ustr::Ustr;

use crate::sql::{pg::get_postgres_connect_options, queries::DatabaseQueries};

// Task and connection names
const CACHE_PROCESS: &str = "cache-process";

fn blocking_recv<T>(rx: &std::sync::mpsc::Receiver<T>) -> Result<T, std::sync::mpsc::RecvError> {
    let on_runtime = tokio::runtime::Handle::try_current()
        .is_ok_and(|handle| handle.id() == get_runtime().handle().id());
    if on_runtime {
        tokio::task::block_in_place(|| rx.recv())
    } else {
        rx.recv()
    }
}

async fn with_response_timeout<T>(
    timeout: Duration,
    operation: impl std::future::Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    tokio::time::timeout(timeout, operation).await?
}

async fn reply_to_general_delete(
    timeout: Duration,
    reply: std::sync::mpsc::SyncSender<anyhow::Result<u64>>,
    operation: impl std::future::Future<Output = anyhow::Result<u64>>,
) {
    let _ = reply.send(with_response_timeout(timeout, operation).await);
}

/// Configuration for a Postgres-backed cache database.
///
/// Missing fields are resolved from Postgres environment variables and then built-in defaults.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(
        module = "nautilus_trader.core.nautilus_pyo3.infrastructure",
        from_py_object
    )
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.infrastructure")
)]
pub struct PostgresCacheConfig {
    /// The Postgres host address.
    pub host: Option<String>,
    /// The Postgres port.
    pub port: Option<u16>,
    /// The Postgres account username.
    pub username: Option<String>,
    /// The Postgres account password.
    pub password: Option<String>,
    /// The Postgres database name.
    pub database: Option<String>,
    pub ssl: bool,
    pub connection_timeout: u64,
    pub response_timeout: u64,
    pub number_of_retries: u32,
    pub exponent_base: u64,
    pub max_delay: u64,
    pub factor: u64,
}

impl Default for PostgresCacheConfig {
    fn default() -> Self {
        Self {
            host: None,
            port: None,
            username: None,
            password: None,
            database: None,
            ssl: false,
            connection_timeout: 20,
            response_timeout: 20,
            number_of_retries: 100,
            exponent_base: 2,
            max_delay: 1000,
            factor: 2,
        }
    }
}

impl PostgresCacheConfig {
    fn retry_delay(&self, index: u32) -> Duration {
        Duration::from_millis(
            self.factor
                .saturating_mul(self.exponent_base.saturating_pow(index))
                .min(self.max_delay),
        )
    }

    async fn connect_pool(&self, options: PgConnectOptions) -> Result<PgPool, sqlx::Error> {
        self.connect_with_retries(|| {
            PgPoolOptions::new()
                .acquire_timeout(Duration::from_secs(self.connection_timeout))
                .connect_with(options.clone())
        })
        .await
    }

    async fn connect_with_retries<T, F, Fut>(&self, mut connect: F) -> Result<T, sqlx::Error>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T, sqlx::Error>>,
    {
        for attempt in 0..=self.number_of_retries {
            let result = connect().await;
            match result {
                Ok(pool) => return Ok(pool),
                Err(e) if attempt == self.number_of_retries => return Err(e),
                Err(_) => tokio::time::sleep(self.retry_delay(attempt)).await,
            }
        }
        unreachable!("the final connection attempt returns")
    }
}

impl Debug for PostgresCacheConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let redacted = self.password.as_ref().map(|_| "***");
        f.debug_struct(stringify!(PostgresCacheConfig))
            .field("host", &self.host)
            .field("port", &self.port)
            .field("username", &self.username)
            .field("password", &redacted)
            .field("database", &self.database)
            .field("ssl", &self.ssl)
            .field("connection_timeout", &self.connection_timeout)
            .field("response_timeout", &self.response_timeout)
            .field("number_of_retries", &self.number_of_retries)
            .field("exponent_base", &self.exponent_base)
            .field("max_delay", &self.max_delay)
            .field("factor", &self.factor)
            .finish()
    }
}

#[cfg(test)]
mod tests {

    #[tokio::test]
    async fn test_owned_commands_record_adapter_owner() {
        use nautilus_model::{
            accounts::CashAccount,
            enums::{OrderSide, OrderType},
            events::account::stubs::cash_account_state_million_usd,
            instruments::stubs::currency_pair_ethusdt,
            orders::{builder::OrderTestBuilder, stubs::TestOrderEventStubs},
            types::{Price, Quantity},
        };
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://localhost/unused")
            .unwrap();
        pool.close().await;
        let owner = TraderId::from("A-001");
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let database = PostgresCacheDatabase {
            trader_id: owner,
            pool,
            tx,
            handle: None,
            response_timeout: Duration::from_secs(1),
        };
        let instrument = InstrumentAny::CurrencyPair(currency_pair_ethusdt());
        let order = OrderTestBuilder::new(OrderType::Market)
            .trader_id(owner)
            .instrument_id(instrument.id())
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.0"))
            .build();
        let fill = TestOrderEventStubs::filled(
            &order,
            &instrument,
            None,
            Some(PositionId::from("P-001")),
            Some(Price::from("100.0")),
            Some(Quantity::from("1.0")),
            None,
            None,
            None,
            Some(AccountId::from("SIM-001")),
        );
        let position = Position::new(&instrument, fill.into());
        let account = AccountAny::Cash(CashAccount::new(
            cash_account_state_million_usd("1000000 USD", "0 USD", "1000000 USD"),
            false,
            false,
        ));
        database.add_currency(&Currency::USD()).unwrap();
        database.add_instrument(&instrument).unwrap();
        database.add_account(&account).unwrap();
        database.update_account(&account).unwrap();
        database.add_order(&order, None).unwrap();
        database
            .update_order(&OrderEventAny::Initialized(order_initialized_event(&order)))
            .unwrap();
        database
            .add_order_snapshot(&OrderSnapshot::from(order.clone()))
            .unwrap();
        database.add_position(&position).unwrap();
        database.update_position(&position).unwrap();
        database
            .add_position_snapshot(&PositionSnapshot::from(&position, None))
            .unwrap();
        database
            .index_order_position(order.client_order_id(), position.id)
            .unwrap();
        let mut count = 0;
        while let Ok(command) = rx.try_recv() {
            let recorded_owner = match command {
                DatabaseQuery::AddCurrency(owner, _)
                | DatabaseQuery::AddInstrument(owner, _)
                | DatabaseQuery::AddAccount(owner, _, _)
                | DatabaseQuery::AddOrder(owner, _, _)
                | DatabaseQuery::UpdateOrder(owner, _)
                | DatabaseQuery::AddOrderSnapshot(owner, _)
                | DatabaseQuery::AddPosition(owner, _, _)
                | DatabaseQuery::UpdatePosition(owner, _)
                | DatabaseQuery::AddPositionSnapshot(owner, _)
                | DatabaseQuery::IndexOrderPosition(owner, _, _) => owner,
                other => panic!("unexpected command: {other:?}"),
            };
            assert_eq!(recorded_owner, owner);
            count += 1;
        }
        assert_eq!(count, 11);
    }

    #[tokio::test]
    async fn test_mismatched_payloads_are_refused_before_queueing() {
        use nautilus_model::{
            enums::{OrderSide, OrderType},
            instruments::stubs::currency_pair_ethusdt,
            orders::{builder::OrderTestBuilder, stubs::TestOrderEventStubs},
            types::{Price, Quantity},
        };
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://localhost/unused")
            .unwrap();
        pool.close().await;
        let owner = TraderId::from("A-001");
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let database = PostgresCacheDatabase {
            trader_id: owner,
            pool,
            tx,
            handle: None,
            response_timeout: Duration::from_secs(1),
        };
        let instrument = InstrumentAny::CurrencyPair(currency_pair_ethusdt());
        let foreign_order = OrderTestBuilder::new(OrderType::Market)
            .trader_id(TraderId::from("B-001"))
            .instrument_id(instrument.id())
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.0"))
            .build();
        let foreign_fill = TestOrderEventStubs::filled(
            &foreign_order,
            &instrument,
            None,
            Some(PositionId::from("P-002")),
            Some(Price::from("100.0")),
            Some(Quantity::from("1.0")),
            None,
            None,
            None,
            Some(AccountId::from("SIM-001")),
        );
        let foreign_position = Position::new(&instrument, foreign_fill.into());
        assert!(database.add_order(&foreign_order, None).is_err());
        assert!(
            database
                .update_order(&OrderEventAny::Initialized(order_initialized_event(
                    &foreign_order
                )))
                .is_err()
        );
        assert!(
            database
                .add_order_snapshot(&OrderSnapshot::from(foreign_order.clone()))
                .is_err()
        );
        assert!(database.add_position(&foreign_position).is_err());
        assert!(database.update_position(&foreign_position).is_err());
        assert!(
            database
                .add_position_snapshot(&PositionSnapshot::from(&foreign_position, None))
                .is_err()
        );
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        assert_eq!(foreign_order.trader_id(), TraderId::from("B-001"));
        assert_eq!(foreign_position.trader_id, TraderId::from("B-001"));
    }

    #[tokio::test]
    async fn test_trader_flush_fifo_timeout_acknowledges_failure_and_delivers_next_result() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://localhost/unused")
            .unwrap();
        pool.close().await;
        let owner = TraderId::from("A-001");
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let observed = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let records = observed.clone();
        let handle = get_runtime().spawn(async move {
            let mut values = AHashMap::new();
            let mut first = true;
            while let Some(command) = rx.recv().await {
                match command {
                    DatabaseQuery::Add(trader_id, key, value) => {
                        assert_eq!(trader_id, owner);
                        records.lock().unwrap().push("add");
                        values.insert(key, value);
                    }
                    DatabaseQuery::FlushTrader { trader_id, reply } => {
                        assert_eq!(trader_id, owner);
                        records.lock().unwrap().push("flush");
                        if first {
                            first = false;
                            reply_to_general_delete(
                                Duration::from_millis(1),
                                reply,
                                std::future::pending::<anyhow::Result<u64>>(),
                            )
                            .await;
                        } else {
                            let count = u64::try_from(values.len()).unwrap();
                            values.clear();
                            reply.send(Ok(count)).unwrap();
                        }
                    }
                    DatabaseQuery::Close => {
                        records.lock().unwrap().push("close");
                        break;
                    }
                    other => panic!("unexpected command: {other:?}"),
                }
            }
        });
        let mut database = PostgresCacheDatabase {
            trader_id: owner,
            pool,
            tx,
            handle: Some(handle),
            response_timeout: Duration::from_secs(1),
        };
        database
            .add("old".into(), Bytes::from_static(b"old"))
            .unwrap();
        assert!(
            database
                .flush_trader(&owner)
                .unwrap_err()
                .downcast_ref::<tokio::time::error::Elapsed>()
                .is_some()
        );
        database
            .add("later".into(), Bytes::from_static(b"later"))
            .unwrap();
        assert_eq!(database.flush_trader(&owner).unwrap(), 2);
        assert_eq!(database.flush_trader(&owner).unwrap(), 0);
        assert!(database.traders().is_err());
        database.close().unwrap();
        assert_eq!(
            *observed.lock().unwrap(),
            vec!["add", "flush", "add", "flush", "flush", "close"]
        );
    }

    use rstest::rstest;
    use serde_json::json;

    use super::*;

    #[rstest]
    fn test_default_postgres_cache_config() {
        let config = PostgresCacheConfig::default();

        assert_eq!(config.host, None);
        assert_eq!(config.port, None);
        assert_eq!(config.username, None);
        assert_eq!(config.password, None);
        assert_eq!(config.database, None);
    }

    #[tokio::test]
    async fn test_general_delete_timeout_is_acknowledged_and_next_result_is_delivered() {
        let (reply, rx) = std::sync::mpsc::sync_channel(1);
        tokio::time::timeout(
            Duration::from_secs(1),
            reply_to_general_delete(
                Duration::from_millis(1),
                reply,
                std::future::pending::<anyhow::Result<u64>>(),
            ),
        )
        .await
        .expect("delete acknowledgement must finish after its response timeout");
        assert!(
            rx.try_recv()
                .unwrap()
                .unwrap_err()
                .downcast_ref::<tokio::time::error::Elapsed>()
                .is_some()
        );
        let (reply, rx) = std::sync::mpsc::sync_channel(1);
        reply_to_general_delete(
            Duration::from_secs(1),
            reply,
            std::future::ready(Err(anyhow::anyhow!("query refused"))),
        )
        .await;
        assert_eq!(
            rx.try_recv().unwrap().unwrap_err().to_string(),
            "query refused"
        );
        let (reply, rx) = std::sync::mpsc::sync_channel(1);
        reply_to_general_delete(Duration::from_secs(1), reply, std::future::ready(Ok(1))).await;
        assert_eq!(rx.try_recv().unwrap().unwrap(), 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_general_commands_bind_owner_and_preserve_fifo() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://localhost/unused")
            .unwrap();
        pool.close().await;
        let owner = TraderId::from("TESTER-000");
        let observed = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let records = observed.clone();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

        let handle = get_runtime().spawn(async move {
            let mut values = AHashMap::new();

            while let Some(command) = rx.recv().await {
                match command {
                    DatabaseQuery::Add(trader_id, key, value) => {
                        assert_eq!(trader_id, owner);
                        records.lock().unwrap().push("add");
                        values.insert(key, value);
                    }
                    DatabaseQuery::DeleteGeneral {
                        trader_id,
                        key,
                        reply,
                    } => {
                        assert_eq!(trader_id, owner);
                        records.lock().unwrap().push("delete");
                        reply
                            .send(Ok(u64::from(values.remove(&key).is_some())))
                            .unwrap();
                    }
                    DatabaseQuery::Close => {
                        records.lock().unwrap().push("close");
                        break;
                    }
                    _ => panic!("unexpected command in general connection double"),
                }
            }
        });
        let mut database = PostgresCacheDatabase {
            trader_id: owner,
            pool,
            tx,
            handle: Some(handle),
            response_timeout: Duration::from_secs(1),
        };
        database.add("document".to_string(), Bytes::new()).unwrap();
        assert_eq!(database.delete_general("document").unwrap(), 1);
        database
            .add("document".to_string(), Bytes::from_static(b"later"))
            .unwrap();
        assert_eq!(database.delete_general("document").unwrap(), 1);
        assert_eq!(database.delete_general("document").unwrap(), 0);
        database.close().unwrap();
        assert_eq!(
            *observed.lock().unwrap(),
            vec!["add", "delete", "add", "delete", "delete", "close"]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_general_database_failures_propagate_through_reader_and_writer() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://localhost/unused")
            .unwrap();
        pool.close().await;
        let timeout = Duration::from_secs(1);
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let handle = get_runtime().spawn(PostgresCacheDatabase::process_commands(
            rx,
            pool.clone(),
            timeout,
        ));
        let mut database = PostgresCacheDatabase {
            trader_id: TraderId::from("TESTER-000"),
            pool,
            tx,
            handle: Some(handle),
            response_timeout: timeout,
        };
        assert!(database.load().is_err());
        assert!(database.load_general("document").is_err());
        assert!(database.keys_general("").is_err());
        let e = database.delete_general("document").unwrap_err();
        assert!(matches!(
            e.downcast_ref::<sqlx::Error>(),
            Some(sqlx::Error::PoolClosed)
        ));
        database.close().unwrap();
    }

    #[rstest]
    fn test_postgres_retry_backoff_is_bounded_and_saturating() {
        let config = PostgresCacheConfig::default();
        assert_eq!(config.retry_delay(0), Duration::from_millis(2));
        assert_eq!(config.retry_delay(1), Duration::from_millis(4));
        assert_eq!(config.retry_delay(u32::MAX), Duration::from_secs(1));
        let config = PostgresCacheConfig {
            factor: u64::MAX,
            ..config
        };
        assert_eq!(config.retry_delay(0), Duration::from_secs(1));
    }

    #[tokio::test]
    async fn test_postgres_connection_retry_count_and_terminal_failure() {
        let config = PostgresCacheConfig {
            number_of_retries: 2,
            max_delay: 0,
            ..Default::default()
        };
        let mut calls = 0;
        let result: Result<(), _> = config
            .connect_with_retries(|| {
                calls += 1;
                std::future::ready(Err(sqlx::Error::PoolClosed))
            })
            .await;
        assert!(matches!(result, Err(sqlx::Error::PoolClosed)));
        assert_eq!(calls, 3);
        let mut calls = 0;
        let result = config
            .connect_with_retries(|| {
                calls += 1;
                std::future::ready(if calls == 1 {
                    Err(sqlx::Error::PoolClosed)
                } else {
                    Ok(42)
                })
            })
            .await
            .unwrap();
        assert_eq!(result, 42);
        assert_eq!(calls, 2);
    }

    #[rstest]
    fn test_postgres_connection_config_round_trip_and_redaction() {
        let config = PostgresCacheConfig {
            host: Some("test-host".to_string()),
            port: Some(6543),
            username: Some("test-user".to_string()),
            password: Some("secret-password".to_string()),
            database: Some("test-database".to_string()),
            ssl: true,
            connection_timeout: 3,
            response_timeout: 4,
            number_of_retries: 5,
            exponent_base: 6,
            max_delay: 7,
            factor: 8,
        };
        let encoded = serde_json::to_vec(&config).unwrap();
        assert_eq!(
            serde_json::from_slice::<PostgresCacheConfig>(&encoded).unwrap(),
            config
        );
        let debug = format!("{config:?}");
        assert!(!debug.contains("secret-password"));
        assert!(debug.contains("***"));
    }

    #[rstest]
    fn test_deserialize_postgres_cache_config() {
        let config_json = json!({
            "host": "localhost",
            "port": 5432,
            "username": "user",
            "password": "pass",
            "database": "nautilus"
        });

        let config: PostgresCacheConfig = serde_json::from_value(config_json).unwrap();

        assert_eq!(config.host, Some("localhost".to_string()));
        assert_eq!(config.port, Some(5432));
        assert_eq!(config.username, Some("user".to_string()));
        assert_eq!(config.password, Some("pass".to_string()));
        assert_eq!(config.database, Some("nautilus".to_string()));
    }

    #[rstest]
    fn test_deserialize_postgres_cache_config_rejects_type_selector() {
        let config_json = json!({
            "type": "postgres",
        });

        let error = serde_json::from_value::<PostgresCacheConfig>(config_json).unwrap_err();

        assert!(error.to_string().contains("unknown field `type`"));
    }
}

#[async_trait::async_trait]
impl CacheDatabaseFactory for PostgresCacheConfig {
    async fn create(
        &self,
        trader_id: TraderId,
        _instance_id: UUID4,
        config: CacheConfig,
    ) -> anyhow::Result<Box<dyn CacheDatabaseAdapter>> {
        anyhow::ensure!(
            !config.use_instance_id,
            "PostgreSQL general documents do not support use_instance_id"
        );
        let database = PostgresCacheDatabase::connect(trader_id, self.clone()).await?;
        Ok(Box::new(database))
    }
}

#[derive(Debug)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.core.nautilus_pyo3.infrastructure")
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.infrastructure")
)]
pub struct PostgresCacheDatabase {
    pub trader_id: TraderId,
    pub pool: PgPool,
    response_timeout: Duration,
    tx: tokio::sync::mpsc::UnboundedSender<DatabaseQuery>,
    handle: Option<tokio::task::JoinHandle<()>>,
}

#[allow(
    clippy::large_enum_variant,
    reason = "variant sizes vary with feature unification; allow stays silent when the lint does not fire"
)]
#[derive(Debug, Clone)]
pub enum DatabaseQuery {
    Close,
    Add(TraderId, String, Vec<u8>),
    DeleteGeneral {
        trader_id: TraderId,
        key: String,
        reply: std::sync::mpsc::SyncSender<anyhow::Result<u64>>,
    },
    FlushTrader {
        trader_id: TraderId,
        reply: std::sync::mpsc::SyncSender<anyhow::Result<u64>>,
    },
    AddCurrency(TraderId, Currency),
    AddInstrument(TraderId, InstrumentAny),
    AddOrder(TraderId, OrderInitialized, Option<ClientId>),
    AddOrderSnapshot(TraderId, OrderSnapshot),
    AddPosition(TraderId, PositionId, OrderFilled),
    AddPositionSnapshot(TraderId, PositionSnapshot),
    AddAccount(TraderId, AccountState, bool),
    AddSignal(TraderId, Signal),
    AddCustom(TraderId, CustomData),
    AddQuote(TraderId, QuoteTick),
    AddTrade(TraderId, TradeTick),
    AddBar(TraderId, Bar),
    UpdateOrder(TraderId, OrderEventAny),
    UpdatePosition(TraderId, OrderFilled),
    IndexOrderPosition(TraderId, ClientOrderId, PositionId),
}

impl PostgresCacheDatabase {
    /// Connects to the Postgres cache database using the provided connection parameters.
    ///
    /// # Errors
    ///
    /// Returns an error if establishing the database connection fails.
    ///
    pub async fn connect(
        trader_id: TraderId,
        config: PostgresCacheConfig,
    ) -> Result<Self, sqlx::Error> {
        let options: PgConnectOptions = get_postgres_connect_options(
            config.host.clone(),
            config.port,
            config.username.clone(),
            config.password.clone(),
            config.database.clone(),
        )
        .into();
        let options = options.ssl_mode(if config.ssl {
            PgSslMode::VerifyFull
        } else {
            PgSslMode::Disable
        });
        let pool = config.connect_pool(options.clone()).await?;
        check_schema_migrated(&pool).await?;
        let writer_pool = config.connect_pool(options).await?;
        let response_timeout = Duration::from_secs(config.response_timeout);
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<DatabaseQuery>();

        let handle = get_runtime().spawn(async move {
            Box::pin(Self::process_commands(rx, writer_pool, response_timeout)).await;
        });
        Ok(Self {
            trader_id,
            pool,
            response_timeout,
            tx,
            handle: Some(handle),
        })
    }

    async fn process_commands(
        mut rx: tokio::sync::mpsc::UnboundedReceiver<DatabaseQuery>,
        pool: PgPool,
        response_timeout: Duration,
    ) {
        log_task_started(CACHE_PROCESS);

        // Buffering
        let mut buffer: VecDeque<DatabaseQuery> = VecDeque::new();

        // TODO: expose this via configuration once tests are fixed
        let buffer_interval = Duration::from_millis(0);

        // A sleep used to trigger periodic flushing of the buffer.
        // When `buffer_interval` is zero we skip using the timer and flush immediately
        // after every message.
        let flush_timer = tokio::time::sleep(buffer_interval);
        tokio::pin!(flush_timer);

        // Continue to receive and handle messages until channel is hung up
        loop {
            tokio::select! {
                maybe_msg = rx.recv() => {
                    let result = Box::pin(handle_query(
                        maybe_msg,
                        &mut buffer,
                        buffer_interval,
                        &pool,
                        response_timeout,
                    ))
                    .await;

                    if result.is_break() {
                        break;
                    }
                }
                () = &mut flush_timer, if !buffer_interval.is_zero() => {
                    flush_buffer(&mut buffer, &pool, &mut flush_timer, buffer_interval, response_timeout).await;
                }
            }
        }

        if !buffer.is_empty() {
            drain_buffer(&pool, &mut buffer, response_timeout).await;
        }

        log_task_stopped(CACHE_PROCESS);
        pool.close().await;
    }
}

// Fails fast when the connected database predates the exact-average columns.
//
// Both directions of the mismatch are otherwise silent: `numeric -> double precision` is an
// implicit cast so writes truncate, and the row readers use `.ok().flatten()` so reads degrade
// to `None`. A column absent altogether is left to the query that first touches it.
pub(crate) async fn check_schema_migrated(pool: &PgPool) -> Result<(), sqlx::Error> {
    crate::sql::pg::check_cache_ownership_schema(pool)
        .await
        .map_err(|error| {
            sqlx::Error::Configuration(
                format!("{error:#}: for a pre-st.46 database run `nautilus database migrate-general --owners PATH` first, then `nautilus database migrate-cache --owners PATH`; an st.46 database needs only migrate-cache").into(),
            )
        })?;
    let stale: Vec<String> = sqlx::query_scalar(
        "SELECT table_name || '.' || column_name || ' (' || data_type || ')'
        FROM information_schema.columns
        WHERE table_schema = current_schema()
          AND (table_name, column_name) IN (('order', 'avg_px'), ('order', 'slippage'))
          AND data_type <> 'numeric'
        ORDER BY table_name, column_name",
    )
    .fetch_all(pool)
    .await?;

    if stale.is_empty() {
        return Ok(());
    }

    Err(sqlx::Error::Configuration(
        format!(
            "Postgres schema is out of date, {} should be `numeric`: run `nautilus database init` to migrate",
            stale.join(", ")
        )
        .into(),
    ))
}

async fn handle_query(
    maybe_msg: Option<DatabaseQuery>,
    buffer: &mut VecDeque<DatabaseQuery>,
    buffer_interval: Duration,
    pool: &PgPool,
    response_timeout: Duration,
) -> ControlFlow<()> {
    let Some(msg) = maybe_msg else {
        log::debug!("Command channel closed");
        return ControlFlow::Break(());
    };

    if matches!(msg, DatabaseQuery::Close) {
        if !buffer.is_empty() {
            drain_buffer(pool, buffer, response_timeout).await;
        }
        return ControlFlow::Break(());
    }

    buffer.push_back(msg);

    if buffer_interval.is_zero() {
        drain_buffer(pool, buffer, response_timeout).await;
    }

    ControlFlow::Continue(())
}

async fn flush_buffer(
    buffer: &mut VecDeque<DatabaseQuery>,
    pool: &PgPool,
    flush_timer: &mut Pin<&mut tokio::time::Sleep>,
    buffer_interval: Duration,
    response_timeout: Duration,
) {
    if !buffer.is_empty() {
        drain_buffer(pool, buffer, response_timeout).await;
    }
    flush_timer.as_mut().reset(Instant::now() + buffer_interval);
}

/// Retrieves a `PostgresCacheDatabase` using default connection options.
///
/// # Errors
///
/// Returns an error if connecting to the database or initializing the cache adapter fails.
pub async fn get_pg_cache_database(trader_id: TraderId) -> anyhow::Result<PostgresCacheDatabase> {
    Ok(PostgresCacheDatabase::connect(trader_id, PostgresCacheConfig::default()).await?)
}

#[async_trait::async_trait]
impl CacheDatabaseAdapter for PostgresCacheDatabase {
    fn flush_trader(&self, trader_id: &TraderId) -> anyhow::Result<u64> {
        let (reply, rx) = std::sync::mpsc::sync_channel(1);
        self.tx.send(DatabaseQuery::FlushTrader {
            trader_id: *trader_id,
            reply,
        })?;
        blocking_recv(&rx)?
    }

    fn traders(&self) -> anyhow::Result<Vec<TraderId>> {
        let pool = self.pool.clone();
        let timeout = self.response_timeout;
        let (reply, rx) = std::sync::mpsc::sync_channel(1);
        get_runtime().spawn(async move {
            let result = with_response_timeout(timeout, DatabaseQueries::traders(&pool)).await;
            let _ = reply.send(result);
        });
        blocking_recv(&rx)?
    }

    fn trader_id(&self) -> TraderId {
        self.trader_id
    }

    fn keys_general_all(&self, prefix: &str) -> anyhow::Result<Vec<(TraderId, String)>> {
        let pool = self.pool.clone();
        let prefix = prefix.to_string();
        let timeout = self.response_timeout;
        let (tx, rx) = std::sync::mpsc::sync_channel(1);

        get_runtime().spawn(async move {
            let result =
                with_response_timeout(timeout, DatabaseQueries::keys_general_all(&pool, &prefix))
                    .await;
            let _ = tx.send(result);
        });
        blocking_recv(&rx)?
    }

    fn load_general(&self, key: &str) -> anyhow::Result<Option<Bytes>> {
        self.load_general_for(&self.trader_id, key)
    }

    fn load_general_for(&self, trader_id: &TraderId, key: &str) -> anyhow::Result<Option<Bytes>> {
        let pool = self.pool.clone();
        let trader_id = *trader_id;
        let key = key.to_string();
        let (tx, rx) = std::sync::mpsc::sync_channel(1);

        get_runtime().spawn(async move {
            let result = DatabaseQueries::load_general(&pool, &trader_id, &key)
                .await
                .map(|value| value.map(Bytes::from));
            let _ = tx.send(result);
        });
        blocking_recv(&rx)?
    }

    fn delete_general(&self, key: &str) -> anyhow::Result<u64> {
        self.delete_general_for(&self.trader_id, key)
    }

    fn delete_general_for(&self, trader_id: &TraderId, key: &str) -> anyhow::Result<u64> {
        let (reply, rx) = std::sync::mpsc::sync_channel(1);
        self.tx.send(DatabaseQuery::DeleteGeneral {
            trader_id: *trader_id,
            key: key.to_string(),
            reply,
        })?;
        blocking_recv(&rx)?
    }

    fn keys_general(&self, prefix: &str) -> anyhow::Result<Vec<String>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let prefix = prefix.to_string();
        let timeout = self.response_timeout;
        let (tx, rx) = std::sync::mpsc::sync_channel(1);

        get_runtime().spawn(async move {
            let result = with_response_timeout(
                timeout,
                DatabaseQueries::keys_general(&pool, &trader_id, &prefix),
            )
            .await;
            let _ = tx.send(result);
        });
        blocking_recv(&rx)?
    }

    fn close(&mut self) -> anyhow::Result<()> {
        let Some(handle) = self.handle.take() else {
            return Ok(());
        };
        let pool = self.pool.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let sent = self
            .tx
            .send(DatabaseQuery::Close)
            .map_err(anyhow::Error::from);
        log_task_awaiting("cache-write");

        get_runtime().spawn(async move {
            let result = handle.await.map_err(anyhow::Error::from).and(sent);
            pool.close().await;
            let _ = tx.send(result);
        });
        blocking_recv(&rx)?
    }

    fn flush(&mut self) -> anyhow::Result<()> {
        let pool = self.pool.clone();
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::task::block_in_place(|| {
            get_runtime().block_on(async {
                if let Err(e) = DatabaseQueries::truncate(&pool).await {
                    log::error!("Error flushing pool: {e:?}");
                }

                if let Err(e) = tx.send(()) {
                    log::error!("Error sending flush result: {e:?}");
                }
            });
        });

        Ok(rx.recv()?)
    }

    async fn load_all(&self) -> anyhow::Result<CacheMap> {
        let (currencies, instruments, synthetics, accounts, orders, positions) = try_join!(
            self.load_currencies(),
            self.load_instruments(),
            self.load_synthetics(),
            self.load_accounts(),
            self.load_orders(),
            self.load_positions()
        )
        .map_err(|e| anyhow::anyhow!("Error loading cache data: {e}"))?;

        // For now, we don't load greeks and yield curves from the database
        // This will be implemented in the future
        let greeks = AHashMap::new();
        let yield_curves = AHashMap::new();

        Ok(CacheMap {
            currencies,
            instruments,
            synthetics,
            accounts,
            orders,
            positions,
            greeks,
            yield_curves,
        })
    }

    fn load(&self) -> anyhow::Result<AHashMap<String, Bytes>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let (tx, rx) = std::sync::mpsc::channel();

        get_runtime().spawn(async move {
            let result = DatabaseQueries::load(&pool, &trader_id).await.map(|items| {
                items
                    .into_iter()
                    .map(|(key, value)| (key, Bytes::from(value)))
                    .collect()
            });
            let _ = tx.send(result);
        });
        blocking_recv(&rx)?
    }

    async fn load_currencies(&self) -> anyhow::Result<AHashMap<Ustr, Currency>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::spawn(async move {
            let result = DatabaseQueries::load_currencies(&pool, &trader_id).await;
            match result {
                Ok(currencies) => {
                    let mapping = currencies
                        .into_iter()
                        .map(|currency| (currency.code, currency))
                        .collect();

                    if let Err(e) = tx.send(mapping) {
                        log::error!("Failed to send currencies: {e:?}");
                    }
                }
                Err(e) => {
                    log::error!("Failed to load currencies: {e:?}");
                    if let Err(e) = tx.send(AHashMap::new()) {
                        log::error!("Failed to send empty currencies: {e:?}");
                    }
                }
            }
        });
        Ok(rx.recv()?)
    }

    async fn load_instruments(&self) -> anyhow::Result<AHashMap<InstrumentId, InstrumentAny>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::spawn(async move {
            let result = DatabaseQueries::load_instruments(&pool, &trader_id).await;
            match result {
                Ok(instruments) => {
                    let mapping = instruments
                        .into_iter()
                        .map(|instrument| (instrument.id(), instrument))
                        .collect();

                    if let Err(e) = tx.send(mapping) {
                        log::error!("Failed to send instruments: {e:?}");
                    }
                }
                Err(e) => {
                    log::error!("Failed to load instruments: {e:?}");
                    if let Err(e) = tx.send(AHashMap::new()) {
                        log::error!("Failed to send empty instruments: {e:?}");
                    }
                }
            }
        });
        Ok(rx.recv()?)
    }

    async fn load_synthetics(&self) -> anyhow::Result<AHashMap<InstrumentId, SyntheticInstrument>> {
        Ok(AHashMap::new())
    }

    async fn load_accounts(&self) -> anyhow::Result<AHashMap<AccountId, AccountAny>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::spawn(async move {
            let result = DatabaseQueries::load_accounts(&pool, &trader_id).await;
            match result {
                Ok(accounts) => {
                    let mapping = accounts
                        .into_iter()
                        .map(|account| (account.id(), account))
                        .collect();

                    if let Err(e) = tx.send(mapping) {
                        log::error!("Failed to send accounts: {e:?}");
                    }
                }
                Err(e) => {
                    log::error!("Failed to load accounts: {e:?}");
                    if let Err(e) = tx.send(AHashMap::new()) {
                        log::error!("Failed to send empty accounts: {e:?}");
                    }
                }
            }
        });
        Ok(rx.recv()?)
    }

    async fn load_orders(&self) -> anyhow::Result<AHashMap<ClientOrderId, OrderAny>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::spawn(async move {
            let result = DatabaseQueries::load_orders(&pool, &trader_id).await;
            match result {
                Ok(orders) => {
                    let mapping = orders
                        .into_iter()
                        .map(|order| (order.client_order_id(), order))
                        .collect();

                    if let Err(e) = tx.send(mapping) {
                        log::error!("Failed to send orders: {e:?}");
                    }
                }
                Err(e) => {
                    log::error!("Failed to load orders: {e:?}");
                    if let Err(e) = tx.send(AHashMap::new()) {
                        log::error!("Failed to send empty orders: {e:?}");
                    }
                }
            }
        });
        Ok(rx.recv()?)
    }

    async fn load_positions(&self) -> anyhow::Result<AHashMap<PositionId, Position>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::spawn(async move {
            let result = DatabaseQueries::load_positions(&pool, &trader_id)
                .await
                .map(|positions| {
                    positions
                        .into_iter()
                        .map(|position| (position.id, position))
                        .collect()
                });

            if let Err(e) = tx.send(result) {
                log::error!("Failed to send positions: {e:?}");
            }
        });
        rx.recv()?
    }

    fn load_index_order_position(&self) -> anyhow::Result<AHashMap<ClientOrderId, PositionId>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::spawn(async move {
            let result = DatabaseQueries::load_index_order_position(&pool, &trader_id).await;
            match result {
                Ok(index) => {
                    if let Err(e) = tx.send(index) {
                        log::error!("Failed to send load_index_order_position result: {e:?}");
                    }
                }
                Err(e) => {
                    log::error!("Failed to run query load_index_order_position: {e:?}");
                    if let Err(e) = tx.send(AHashMap::new()) {
                        log::error!("Failed to send empty load_index_order_position result: {e:?}");
                    }
                }
            }
        });
        Ok(rx.recv()?)
    }

    fn load_index_order_client(&self) -> anyhow::Result<AHashMap<ClientOrderId, ClientId>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::spawn(async move {
            let result =
                DatabaseQueries::load_distinct_order_event_client_ids(&pool, &trader_id).await;
            match result {
                Ok(currency) => {
                    if let Err(e) = tx.send(currency) {
                        log::error!("Failed to send load_index_order_client result: {e:?}");
                    }
                }
                Err(e) => {
                    log::error!("Failed to run query load_distinct_order_event_client_ids: {e:?}");
                    if let Err(e) = tx.send(AHashMap::new()) {
                        log::error!("Failed to send empty load_index_order_client result: {e:?}");
                    }
                }
            }
        });
        Ok(rx.recv()?)
    }

    async fn load_currency(&self, code: &Ustr) -> anyhow::Result<Option<Currency>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let code = code.to_owned(); // Clone the code
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::spawn(async move {
            let result = DatabaseQueries::load_currency(&pool, &trader_id, &code).await;
            match result {
                Ok(currency) => {
                    if let Err(e) = tx.send(currency) {
                        log::error!("Failed to send currency {code}: {e:?}");
                    }
                }
                Err(e) => {
                    log::error!("Failed to load currency {code}: {e:?}");
                    if let Err(e) = tx.send(None) {
                        log::error!("Failed to send None for currency {code}: {e:?}");
                    }
                }
            }
        });
        Ok(rx.recv()?)
    }

    async fn load_instrument(
        &self,
        instrument_id: &InstrumentId,
    ) -> anyhow::Result<Option<InstrumentAny>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let instrument_id = instrument_id.to_owned(); // Clone the instrument_id
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::spawn(async move {
            let result = DatabaseQueries::load_instrument(&pool, &trader_id, &instrument_id).await;
            match result {
                Ok(instrument) => {
                    if let Err(e) = tx.send(instrument) {
                        log::error!("Failed to send instrument {instrument_id}: {e:?}");
                    }
                }
                Err(e) => {
                    log::error!("Failed to load instrument {instrument_id}: {e:?}");
                    if let Err(e) = tx.send(None) {
                        log::error!("Failed to send None for instrument {instrument_id}: {e:?}");
                    }
                }
            }
        });
        Ok(rx.recv()?)
    }

    async fn load_synthetic(
        &self,
        instrument_id: &InstrumentId,
    ) -> anyhow::Result<Option<SyntheticInstrument>> {
        anyhow::bail!(
            "load_synthetic not implemented for PostgreSQL cache adapter: {instrument_id}"
        )
    }

    async fn load_account(&self, account_id: &AccountId) -> anyhow::Result<Option<AccountAny>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let account_id = account_id.to_owned();
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::spawn(async move {
            let result = DatabaseQueries::load_account(&pool, &trader_id, &account_id).await;
            match result {
                Ok(account) => {
                    if let Err(e) = tx.send(account) {
                        log::error!("Failed to send account {account_id}: {e:?}");
                    }
                }
                Err(e) => {
                    log::error!("Failed to load account {account_id}: {e:?}");
                    if let Err(e) = tx.send(None) {
                        log::error!("Failed to send None for account {account_id}: {e:?}");
                    }
                }
            }
        });
        Ok(rx.recv()?)
    }

    async fn load_order(
        &self,
        client_order_id: &ClientOrderId,
    ) -> anyhow::Result<Option<OrderAny>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let client_order_id = client_order_id.to_owned();
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::spawn(async move {
            let result = DatabaseQueries::load_order(&pool, &trader_id, &client_order_id).await;
            match result {
                Ok(order) => {
                    if let Err(e) = tx.send(order) {
                        log::error!("Failed to send order {client_order_id}: {e:?}");
                    }
                }
                Err(e) => {
                    log::error!("Failed to load order {client_order_id}: {e:?}");
                    let _ = tx.send(None);
                }
            }
        });
        Ok(rx.recv()?)
    }

    async fn load_position(&self, position_id: &PositionId) -> anyhow::Result<Option<Position>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let position_id = position_id.to_owned();
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::spawn(async move {
            let result = DatabaseQueries::load_position(&pool, &trader_id, &position_id).await;
            if let Err(e) = tx.send(result) {
                log::error!("Failed to send position {position_id}: {e:?}");
            }
        });
        rx.recv()?
    }

    fn load_actor(&self, component_id: &ComponentId) -> anyhow::Result<AHashMap<String, Bytes>> {
        anyhow::bail!("load_actor not implemented for PostgreSQL cache adapter: {component_id}")
    }

    fn delete_actor(&self, _component_id: &ComponentId) -> anyhow::Result<()> {
        todo!()
    }

    fn load_strategy(&self, strategy_id: &StrategyId) -> anyhow::Result<AHashMap<String, Bytes>> {
        anyhow::bail!("load_strategy not implemented for PostgreSQL cache adapter: {strategy_id}")
    }

    fn delete_strategy(&self, _strategy_id: &StrategyId) -> anyhow::Result<()> {
        todo!()
    }

    fn delete_order(&self, client_order_id: &ClientOrderId) -> anyhow::Result<()> {
        anyhow::bail!(
            "delete_order not implemented for PostgreSQL cache adapter: {client_order_id}"
        )
    }

    fn delete_position(&self, position_id: &PositionId) -> anyhow::Result<()> {
        anyhow::bail!("delete_position not implemented for PostgreSQL cache adapter: {position_id}")
    }

    fn delete_account_event(&self, account_id: &AccountId, event_id: &str) -> anyhow::Result<()> {
        anyhow::bail!(
            "delete_account_event not implemented for PostgreSQL cache adapter: {account_id}, {event_id}"
        )
    }

    fn add(&self, key: String, value: Bytes) -> anyhow::Result<()> {
        let query = DatabaseQuery::Add(self.trader_id, key, value.into());
        self.tx
            .send(query)
            .map_err(|e| anyhow::anyhow!("Failed to send query to database message handler: {e}"))
    }

    fn add_currency(&self, currency: &Currency) -> anyhow::Result<()> {
        let query = DatabaseQuery::AddCurrency(self.trader_id, *currency);
        self.tx.send(query).map_err(|e| {
            anyhow::anyhow!("Failed to query add_currency to database message handler: {e}")
        })
    }

    fn add_instrument(&self, instrument: &InstrumentAny) -> anyhow::Result<()> {
        let query = DatabaseQuery::AddInstrument(self.trader_id, instrument.clone());
        self.tx.send(query).map_err(|e| {
            anyhow::anyhow!("Failed to send query add_instrument to database message handler: {e}")
        })
    }

    fn add_synthetic(&self, _synthetic: &SyntheticInstrument) -> anyhow::Result<()> {
        todo!()
    }

    fn add_account(&self, account: &AccountAny) -> anyhow::Result<()> {
        let query = DatabaseQuery::AddAccount(self.trader_id, account_last_event(account)?, false);
        self.tx.send(query).map_err(|e| {
            anyhow::anyhow!("Failed to send query add_account to database message handler: {e}")
        })
    }

    fn add_order(&self, order: &OrderAny, client_id: Option<ClientId>) -> anyhow::Result<()> {
        anyhow::ensure!(
            order.trader_id() == self.trader_id,
            "PostgreSQL mutation trader does not match adapter owner {}",
            self.trader_id
        );
        let query =
            DatabaseQuery::AddOrder(self.trader_id, order_initialized_event(order), client_id);
        self.tx.send(query).map_err(|e| {
            anyhow::anyhow!("Failed to send query add_order to database message handler: {e}")
        })
    }

    fn add_order_snapshot(&self, snapshot: &OrderSnapshot) -> anyhow::Result<()> {
        anyhow::ensure!(
            snapshot.trader_id == self.trader_id,
            "PostgreSQL mutation trader does not match adapter owner {}",
            self.trader_id
        );
        let query = DatabaseQuery::AddOrderSnapshot(self.trader_id, snapshot.to_owned());
        self.tx.send(query).map_err(|e| {
            anyhow::anyhow!(
                "Failed to send query add_order_snapshot to database message handler: {e}"
            )
        })
    }

    fn add_position(&self, position: &Position) -> anyhow::Result<()> {
        let event = position_last_event(position)?;
        anyhow::ensure!(
            event.trader_id == self.trader_id,
            "PostgreSQL mutation trader does not match adapter owner {}",
            self.trader_id
        );
        let query = DatabaseQuery::AddPosition(self.trader_id, position.id, event);
        self.tx.send(query).map_err(|e| {
            anyhow::anyhow!("Failed to send query add_position to database message handler: {e}")
        })
    }

    fn add_position_snapshot(&self, snapshot: &PositionSnapshot) -> anyhow::Result<()> {
        anyhow::ensure!(
            snapshot.trader_id == self.trader_id,
            "PostgreSQL mutation trader does not match adapter owner {}",
            self.trader_id
        );
        let query = DatabaseQuery::AddPositionSnapshot(self.trader_id, snapshot.to_owned());
        self.tx.send(query).map_err(|e| {
            anyhow::anyhow!(
                "Failed to send query add_position_snapshot to database message handler: {e}"
            )
        })
    }

    fn add_order_book(&self, _order_book: &OrderBook) -> anyhow::Result<()> {
        todo!()
    }

    fn add_quote(&self, quote: &QuoteTick) -> anyhow::Result<()> {
        let query = DatabaseQuery::AddQuote(self.trader_id, quote.to_owned());
        self.tx.send(query).map_err(|e| {
            anyhow::anyhow!("Failed to send query add_quote to database message handler: {e}")
        })
    }

    fn load_quotes(&self, instrument_id: &InstrumentId) -> anyhow::Result<Vec<QuoteTick>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let instrument_id = instrument_id.to_owned();
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::spawn(async move {
            let result = DatabaseQueries::load_quotes(&pool, &trader_id, &instrument_id).await;
            match result {
                Ok(quotes) => {
                    if let Err(e) = tx.send(quotes) {
                        log::error!("Failed to send quotes for instrument {instrument_id}: {e:?}");
                    }
                }
                Err(e) => {
                    log::error!("Failed to load quotes for instrument {instrument_id}: {e:?}");
                    if let Err(e) = tx.send(Vec::new()) {
                        log::error!(
                            "Failed to send empty quotes for instrument {instrument_id}: {e:?}"
                        );
                    }
                }
            }
        });
        Ok(rx.recv()?)
    }

    fn add_trade(&self, trade: &TradeTick) -> anyhow::Result<()> {
        let query = DatabaseQuery::AddTrade(self.trader_id, trade.to_owned());
        self.tx.send(query).map_err(|e| {
            anyhow::anyhow!("Failed to send query add_trade to database message handler: {e}")
        })
    }

    fn load_trades(&self, instrument_id: &InstrumentId) -> anyhow::Result<Vec<TradeTick>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let instrument_id = instrument_id.to_owned();
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::spawn(async move {
            let result = DatabaseQueries::load_trades(&pool, &trader_id, &instrument_id).await;
            match result {
                Ok(trades) => {
                    if let Err(e) = tx.send(trades) {
                        log::error!("Failed to send trades for instrument {instrument_id}: {e:?}");
                    }
                }
                Err(e) => {
                    log::error!("Failed to load trades for instrument {instrument_id}: {e:?}");
                    if let Err(e) = tx.send(Vec::new()) {
                        log::error!(
                            "Failed to send empty trades for instrument {instrument_id}: {e:?}"
                        );
                    }
                }
            }
        });
        Ok(rx.recv()?)
    }

    fn add_funding_rate(&self, _funding_rate: &FundingRateUpdate) -> anyhow::Result<()> {
        anyhow::bail!("add_funding_rate not implemented for PostgreSQL cache adapter")
    }

    fn load_funding_rates(
        &self,
        _instrument_id: &InstrumentId,
    ) -> anyhow::Result<Vec<FundingRateUpdate>> {
        anyhow::bail!("load_funding_rates not implemented for PostgreSQL cache adapter")
    }

    fn add_bar(&self, bar: &Bar) -> anyhow::Result<()> {
        let query = DatabaseQuery::AddBar(self.trader_id, bar.to_owned());
        self.tx.send(query).map_err(|e| {
            anyhow::anyhow!("Failed to send query add_bar to database message handler: {e}")
        })
    }

    fn load_bars(&self, instrument_id: &InstrumentId) -> anyhow::Result<Vec<Bar>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let instrument_id = instrument_id.to_owned();
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::spawn(async move {
            let result = DatabaseQueries::load_bars(&pool, &trader_id, &instrument_id).await;
            match result {
                Ok(bars) => {
                    if let Err(e) = tx.send(bars) {
                        log::error!("Failed to send bars for instrument {instrument_id}: {e:?}");
                    }
                }
                Err(e) => {
                    log::error!("Failed to load bars for instrument {instrument_id}: {e:?}");
                    if let Err(e) = tx.send(Vec::new()) {
                        log::error!(
                            "Failed to send empty bars for instrument {instrument_id}: {e:?}"
                        );
                    }
                }
            }
        });
        Ok(rx.recv()?)
    }

    fn add_signal(&self, signal: &Signal) -> anyhow::Result<()> {
        let query = DatabaseQuery::AddSignal(self.trader_id, signal.to_owned());
        self.tx.send(query).map_err(|e| {
            anyhow::anyhow!("Failed to send query add_signal to database message handler: {e}")
        })
    }

    fn load_signals(&self, name: &str) -> anyhow::Result<Vec<Signal>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let name = name.to_owned();
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::spawn(async move {
            let result = DatabaseQueries::load_signals(&pool, &trader_id, &name).await;
            match result {
                Ok(signals) => {
                    if let Err(e) = tx.send(signals) {
                        log::error!("Failed to send signals for '{name}': {e:?}");
                    }
                }
                Err(e) => {
                    log::error!("Failed to load signals for '{name}': {e:?}");
                    if let Err(e) = tx.send(Vec::new()) {
                        log::error!("Failed to send empty signals for '{name}': {e:?}");
                    }
                }
            }
        });
        Ok(rx.recv()?)
    }

    fn add_custom_data(&self, data: &CustomData) -> anyhow::Result<()> {
        let query = DatabaseQuery::AddCustom(self.trader_id, data.to_owned());
        self.tx.send(query).map_err(|e| {
            anyhow::anyhow!("Failed to send query add_signal to database message handler: {e}")
        })
    }

    fn load_custom_data(&self, data_type: &DataType) -> anyhow::Result<Vec<CustomData>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let data_type = data_type.to_owned();
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::spawn(async move {
            let result = DatabaseQueries::load_custom_data(&pool, &trader_id, &data_type).await;
            match result {
                Ok(signals) => {
                    if let Err(e) = tx.send(signals) {
                        log::error!("Failed to send custom data for '{data_type}': {e:?}");
                    }
                }
                Err(e) => {
                    log::error!("Failed to load custom data for '{data_type}': {e:?}");
                    if let Err(e) = tx.send(Vec::new()) {
                        log::error!("Failed to send empty custom data for '{data_type}': {e:?}");
                    }
                }
            }
        });
        Ok(rx.recv()?)
    }

    fn load_order_snapshot(
        &self,
        client_order_id: &ClientOrderId,
    ) -> anyhow::Result<Option<OrderSnapshot>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let client_order_id = client_order_id.to_owned();
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::spawn(async move {
            let result =
                DatabaseQueries::load_order_snapshot(&pool, &trader_id, &client_order_id).await;
            match result {
                Ok(snapshot) => {
                    if let Err(e) = tx.send(snapshot) {
                        log::error!("Failed to send order snapshot {client_order_id}: {e:?}");
                    }
                }
                Err(e) => {
                    log::error!("Failed to load order snapshot {client_order_id}: {e:?}");
                    if let Err(e) = tx.send(None) {
                        log::error!(
                            "Failed to send None for order snapshot {client_order_id}: {e:?}"
                        );
                    }
                }
            }
        });
        Ok(rx.recv()?)
    }

    fn load_position_snapshot(
        &self,
        position_id: &PositionId,
    ) -> anyhow::Result<Option<PositionSnapshot>> {
        let pool = self.pool.clone();
        let trader_id = self.trader_id;
        let position_id = position_id.to_owned();
        let (tx, rx) = std::sync::mpsc::channel();

        tokio::spawn(async move {
            let result =
                DatabaseQueries::load_position_snapshot(&pool, &trader_id, &position_id).await;
            match result {
                Ok(snapshot) => {
                    if let Err(e) = tx.send(snapshot) {
                        log::error!("Failed to send position snapshot {position_id}: {e:?}");
                    }
                }
                Err(e) => {
                    log::error!("Failed to load position snapshot {position_id}: {e:?}");
                    if let Err(e) = tx.send(None) {
                        log::error!(
                            "Failed to send None for position snapshot {position_id}: {e:?}"
                        );
                    }
                }
            }
        });
        Ok(rx.recv()?)
    }

    fn index_venue_order_id(
        &self,
        _client_order_id: ClientOrderId,
        _venue_order_id: VenueOrderId,
    ) -> anyhow::Result<()> {
        todo!()
    }

    fn index_order_position(
        &self,
        client_order_id: ClientOrderId,
        position_id: PositionId,
    ) -> anyhow::Result<()> {
        let query = DatabaseQuery::IndexOrderPosition(self.trader_id, client_order_id, position_id);
        self.tx.send(query).map_err(|e| {
            anyhow::anyhow!(
                "Failed to send query index_order_position to database message handler: {e}"
            )
        })
    }

    fn update_actor(
        &self,
        component_id: &ComponentId,
        _state: &AHashMap<String, Bytes>,
    ) -> anyhow::Result<()> {
        anyhow::bail!("update_actor not implemented for PostgreSQL cache adapter: {component_id}")
    }

    fn update_strategy(
        &self,
        strategy_id: &StrategyId,
        _state: &AHashMap<String, Bytes>,
    ) -> anyhow::Result<()> {
        anyhow::bail!("update_strategy not implemented for PostgreSQL cache adapter: {strategy_id}")
    }

    fn update_account(&self, account: &AccountAny) -> anyhow::Result<()> {
        let query = DatabaseQuery::AddAccount(self.trader_id, account_last_event(account)?, true);
        self.tx.send(query).map_err(|e| {
            anyhow::anyhow!("Failed to send query add_account to database message handler: {e}")
        })
    }

    fn update_order(&self, event: &OrderEventAny) -> anyhow::Result<()> {
        anyhow::ensure!(
            event.trader_id() == self.trader_id,
            "PostgreSQL mutation trader does not match adapter owner {}",
            self.trader_id
        );
        let query = DatabaseQuery::UpdateOrder(self.trader_id, event.clone());
        self.tx.send(query).map_err(|e| {
            anyhow::anyhow!("Failed to send query update_order to database message handler: {e}")
        })
    }

    fn update_position(&self, position: &Position) -> anyhow::Result<()> {
        let query = if position.fill_voids.is_empty() {
            let event = position_last_event(position)?;
            anyhow::ensure!(
                event.trader_id == self.trader_id,
                "PostgreSQL mutation trader does not match adapter owner {}",
                self.trader_id
            );
            DatabaseQuery::UpdatePosition(self.trader_id, event)
        } else {
            let snapshot = PositionSnapshot::from_replay_state(position, None);
            anyhow::ensure!(
                snapshot.trader_id == self.trader_id,
                "PostgreSQL mutation trader does not match adapter owner {}",
                self.trader_id
            );
            DatabaseQuery::AddPositionSnapshot(self.trader_id, snapshot)
        };
        self.tx.send(query).map_err(|e| {
            anyhow::anyhow!("Failed to send query update_position to database message handler: {e}")
        })
    }

    fn snapshot_order_state(&self, _order: &OrderAny) -> anyhow::Result<()> {
        todo!()
    }

    fn snapshot_position_state(
        &self,
        _position: &Position,
        _ts_snapshot: UnixNanos,
        _unrealized_pnl: Option<Money>,
    ) -> anyhow::Result<()> {
        todo!()
    }

    fn heartbeat(&self, _timestamp: UnixNanos) -> anyhow::Result<()> {
        todo!()
    }
}

fn account_last_event(account: &AccountAny) -> anyhow::Result<AccountState> {
    account
        .last_event()
        .ok_or_else(|| anyhow::anyhow!("Cannot persist account with no events: {}", account.id()))
}

fn order_initialized_event(order: &OrderAny) -> OrderInitialized {
    order.init_event().clone()
}

fn position_last_event(position: &Position) -> anyhow::Result<OrderFilled> {
    position
        .last_event()
        .ok_or_else(|| anyhow::anyhow!("Cannot persist position with no events: {}", position.id))
}

#[expect(
    clippy::too_many_lines,
    reason = "database command dispatch enumerates each cache query variant explicitly"
)]
async fn drain_buffer(
    pool: &PgPool,
    buffer: &mut VecDeque<DatabaseQuery>,
    response_timeout: Duration,
) {
    for cmd in buffer.drain(..) {
        let result: anyhow::Result<()> = match cmd {
            DatabaseQuery::Close => Ok(()),
            DatabaseQuery::FlushTrader { trader_id, reply } => {
                reply_to_general_delete(
                    response_timeout,
                    reply,
                    DatabaseQueries::flush_trader(pool, &trader_id),
                )
                .await;
                Ok(())
            }
            DatabaseQuery::DeleteGeneral {
                trader_id,
                key,
                reply,
            } => {
                reply_to_general_delete(
                    response_timeout,
                    reply,
                    DatabaseQueries::delete_general(pool, &trader_id, &key),
                )
                .await;
                Ok(())
            }
            DatabaseQuery::Add(trader_id, key, value) => {
                DatabaseQueries::add(pool, &trader_id, key, value).await
            }
            DatabaseQuery::AddCurrency(trader_id, currency) => {
                DatabaseQueries::add_currency(pool, &trader_id, currency).await
            }
            DatabaseQuery::AddInstrument(trader_id, instrument_any) => match instrument_any {
                InstrumentAny::Betting(instrument) => {
                    DatabaseQueries::add_instrument(
                        pool,
                        &trader_id,
                        "BETTING",
                        Box::new(instrument),
                    )
                    .await
                }
                InstrumentAny::BinaryOption(instrument) => {
                    DatabaseQueries::add_instrument(
                        pool,
                        &trader_id,
                        "BINARY_OPTION",
                        Box::new(instrument),
                    )
                    .await
                }
                InstrumentAny::CryptoFuture(instrument) => {
                    DatabaseQueries::add_instrument(
                        pool,
                        &trader_id,
                        "CRYPTO_FUTURE",
                        Box::new(instrument),
                    )
                    .await
                }
                InstrumentAny::CryptoFuturesSpread(instrument) => {
                    DatabaseQueries::add_instrument(
                        pool,
                        &trader_id,
                        "CRYPTO_FUTURES_SPREAD",
                        Box::new(instrument),
                    )
                    .await
                }
                InstrumentAny::CryptoOption(instrument) => {
                    DatabaseQueries::add_instrument(
                        pool,
                        &trader_id,
                        "CRYPTO_OPTION",
                        Box::new(instrument),
                    )
                    .await
                }
                InstrumentAny::CryptoOptionSpread(instrument) => {
                    DatabaseQueries::add_instrument(
                        pool,
                        &trader_id,
                        "CRYPTO_OPTION_SPREAD",
                        Box::new(instrument),
                    )
                    .await
                }
                InstrumentAny::CryptoPerpetual(instrument) => {
                    DatabaseQueries::add_instrument(
                        pool,
                        &trader_id,
                        "CRYPTO_PERPETUAL",
                        Box::new(instrument),
                    )
                    .await
                }
                InstrumentAny::CurrencyPair(instrument) => {
                    DatabaseQueries::add_instrument(
                        pool,
                        &trader_id,
                        "CURRENCY_PAIR",
                        Box::new(instrument),
                    )
                    .await
                }
                InstrumentAny::Equity(equity) => {
                    DatabaseQueries::add_instrument(pool, &trader_id, "EQUITY", Box::new(equity))
                        .await
                }
                InstrumentAny::FuturesContract(instrument) => {
                    DatabaseQueries::add_instrument(
                        pool,
                        &trader_id,
                        "FUTURES_CONTRACT",
                        Box::new(instrument),
                    )
                    .await
                }
                InstrumentAny::FuturesSpread(instrument) => {
                    DatabaseQueries::add_instrument(
                        pool,
                        &trader_id,
                        "FUTURES_SPREAD",
                        Box::new(instrument),
                    )
                    .await
                }
                InstrumentAny::OptionContract(instrument) => {
                    DatabaseQueries::add_instrument(
                        pool,
                        &trader_id,
                        "OPTION_CONTRACT",
                        Box::new(instrument),
                    )
                    .await
                }
                InstrumentAny::Commodity(instrument) => {
                    DatabaseQueries::add_instrument(
                        pool,
                        &trader_id,
                        "COMMODITY",
                        Box::new(instrument),
                    )
                    .await
                }
                InstrumentAny::IndexInstrument(instrument) => {
                    DatabaseQueries::add_instrument(
                        pool,
                        &trader_id,
                        "INDEX_INSTRUMENT",
                        Box::new(instrument),
                    )
                    .await
                }
                InstrumentAny::Cfd(instrument) => {
                    DatabaseQueries::add_instrument(pool, &trader_id, "CFD", Box::new(instrument))
                        .await
                }
                InstrumentAny::OptionSpread(instrument) => {
                    DatabaseQueries::add_instrument(
                        pool,
                        &trader_id,
                        "OPTION_SPREAD",
                        Box::new(instrument),
                    )
                    .await
                }
                InstrumentAny::PerpetualContract(instrument) => {
                    DatabaseQueries::add_instrument(
                        pool,
                        &trader_id,
                        "PERPETUAL_CONTRACT",
                        Box::new(instrument),
                    )
                    .await
                }
                InstrumentAny::TokenizedAsset(instrument) => {
                    DatabaseQueries::add_instrument(
                        pool,
                        &trader_id,
                        "TOKENIZED_ASSET",
                        Box::new(instrument),
                    )
                    .await
                }
            },
            DatabaseQuery::AddOrder(trader_id, event, client_id) => {
                DatabaseQueries::add_order(pool, &trader_id, event, client_id).await
            }
            DatabaseQuery::AddOrderSnapshot(trader_id, snapshot) => {
                DatabaseQueries::add_order_snapshot(pool, &trader_id, snapshot).await
            }
            DatabaseQuery::AddPosition(trader_id, position_id, event) => {
                DatabaseQueries::add_position(pool, &trader_id, position_id, &event).await
            }
            DatabaseQuery::AddPositionSnapshot(trader_id, snapshot) => {
                DatabaseQueries::add_position_snapshot(pool, &trader_id, snapshot).await
            }
            DatabaseQuery::AddAccount(trader_id, event, updated) => {
                DatabaseQueries::add_account(pool, &trader_id, updated, event).await
            }
            DatabaseQuery::AddSignal(trader_id, signal) => {
                DatabaseQueries::add_signal(pool, &trader_id, &signal).await
            }
            DatabaseQuery::AddCustom(trader_id, data) => {
                DatabaseQueries::add_custom_data(pool, &trader_id, &data).await
            }
            DatabaseQuery::AddQuote(trader_id, quote) => {
                DatabaseQueries::add_quote(pool, &trader_id, &quote).await
            }
            DatabaseQuery::AddTrade(trader_id, trade) => {
                DatabaseQueries::add_trade(pool, &trader_id, &trade).await
            }
            DatabaseQuery::AddBar(trader_id, bar) => {
                DatabaseQueries::add_bar(pool, &trader_id, &bar).await
            }
            DatabaseQuery::UpdateOrder(trader_id, event) => {
                DatabaseQueries::add_order_event(pool, &trader_id, event.into_boxed(), None).await
            }
            DatabaseQuery::UpdatePosition(trader_id, event) => {
                DatabaseQueries::update_position(pool, &trader_id, &event).await
            }
            DatabaseQuery::IndexOrderPosition(trader_id, client_order_id, position_id) => {
                DatabaseQueries::index_order_position(
                    pool,
                    &trader_id,
                    client_order_id,
                    position_id,
                )
                .await
            }
        };

        if let Err(e) = result {
            log::error!("Error on query: {e:?}");
        }
    }
}
