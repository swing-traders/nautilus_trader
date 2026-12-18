use std::{
    collections::{BTreeMap, BTreeSet},
    io::{Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::JoinHandle,
    time::Duration,
};

use nautilus_model::{
    data::{
        DataType,
        stubs::{quote_ethusdt_binance, stub_bar, stub_custom_data, stub_trade_ethusdt_buyer},
    },
    enums::{OrderSide, OrderType},
    events::{
        OrderSnapshot, account::stubs::cash_account_state_million_usd,
        position::snapshot::PositionSnapshot,
    },
    identifiers::{AccountId, ClientOrderId, PositionId, TraderId},
    instruments::{Instrument, InstrumentAny, stubs::currency_pair_ethusdt},
    orders::{Order, builder::OrderTestBuilder, stubs::TestOrderEventStubs},
    position::Position,
    types::{Currency, Price, Quantity},
};
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions, PgSslMode},
};

use super::queries::DatabaseQueries;

#[derive(Clone, Debug)]
struct BoundStatement {
    sql: String,
    values: Vec<Option<Vec<u8>>>,
}

#[derive(Default)]
struct WireState {
    statements: Vec<BoundStatement>,
    connections: usize,
    closed: usize,
    stall_delete: bool,
    fail_sql: Option<&'static str>,
}

struct WireDouble {
    port: u16,
    _listener: TcpListener,
    state: Arc<Mutex<WireState>>,
    stop: Arc<AtomicBool>,
    socket: Arc<Mutex<Option<TcpStream>>>,
    changed: Arc<tokio::sync::Notify>,
    thread: Option<JoinHandle<()>>,
}

impl WireDouble {
    fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let acceptor = listener.try_clone().unwrap();
        let state = Arc::new(Mutex::new(WireState::default()));
        let stop = Arc::new(AtomicBool::new(false));
        let socket = Arc::new(Mutex::new(None::<TcpStream>));
        let changed = Arc::new(tokio::sync::Notify::new());
        let (records, stopped, active, notifications) =
            (state.clone(), stop.clone(), socket.clone(), changed.clone());
        let thread = std::thread::spawn(move || {
            while !stopped.load(Ordering::SeqCst) {
                let (mut stream, _) = acceptor.accept().unwrap();
                if stopped.load(Ordering::SeqCst) {
                    break;
                }
                stream.set_nodelay(true).unwrap();
                *active.lock().unwrap() = Some(stream.try_clone().unwrap());
                records.lock().unwrap().connections += 1;
                serve_connection(&mut stream, &records, &notifications);
                records.lock().unwrap().closed += 1;
                notifications.notify_one();
                *active.lock().unwrap() = None;
            }
        });
        Self {
            port,
            _listener: listener,
            state,
            stop,
            socket,
            changed,
            thread: Some(thread),
        }
    }

    async fn pool(&self) -> PgPool {
        PgPoolOptions::new()
            .max_connections(1)
            .test_before_acquire(false)
            .connect_with(
                PgConnectOptions::new()
                    .host("127.0.0.1")
                    .port(self.port)
                    .username("unit")
                    .database("unit")
                    .ssl_mode(PgSslMode::Disable),
            )
            .await
            .unwrap()
    }

    async fn wait_closed(&self) {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let notified = self.changed.notified();
                if self.state.lock().unwrap().closed > 0 {
                    break;
                }
                notified.await;
            }
        })
        .await
        .unwrap();
    }
}

impl Drop for WireDouble {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(socket) = self.socket.lock().unwrap().as_ref() {
            let _closed = socket.shutdown(Shutdown::Both);
        }
        let _wake = TcpStream::connect(("127.0.0.1", self.port)).unwrap();
        self.thread.take().unwrap().join().unwrap();
    }
}

fn message(stream: &mut TcpStream, tag: u8, data: &[u8]) {
    let mut packet = vec![tag];
    packet.extend_from_slice(&i32::try_from(data.len() + 4).unwrap().to_be_bytes());
    packet.extend_from_slice(data);
    if let Err(error) = stream.write_all(&packet) {
        assert!(
            matches!(
                error.kind(),
                std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
            ),
            "{error}"
        );
    }
}

fn cstring(data: &mut &[u8]) -> String {
    let end = data.iter().position(|byte| *byte == 0).unwrap();
    let value = String::from_utf8(data[..end].to_vec()).unwrap();
    *data = &data[end + 1..];
    value
}

fn i16_value(data: &mut &[u8]) -> i16 {
    let value = i16::from_be_bytes(data[..2].try_into().unwrap());
    *data = &data[2..];
    value
}

fn i32_value(data: &mut &[u8]) -> i32 {
    let value = i32::from_be_bytes(data[..4].try_into().unwrap());
    *data = &data[4..];
    value
}

fn description(stream: &mut TcpStream, columns: &[(&str, u32)], format: i16) {
    let mut data = i16::try_from(columns.len()).unwrap().to_be_bytes().to_vec();
    for (name, oid) in columns {
        data.extend_from_slice(name.as_bytes());
        data.push(0);
        data.extend_from_slice(&0_u32.to_be_bytes());
        data.extend_from_slice(&0_i16.to_be_bytes());
        data.extend_from_slice(&oid.to_be_bytes());
        data.extend_from_slice(&(-1_i16).to_be_bytes());
        data.extend_from_slice(&(-1_i32).to_be_bytes());
        data.extend_from_slice(&format.to_be_bytes());
    }
    message(stream, b'T', &data);
}

fn row(stream: &mut TcpStream, values: &[Option<Vec<u8>>]) {
    let mut data = i16::try_from(values.len()).unwrap().to_be_bytes().to_vec();
    for value in values {
        if let Some(value) = value {
            data.extend_from_slice(&i32::try_from(value.len()).unwrap().to_be_bytes());
            data.extend_from_slice(value);
        } else {
            data.extend_from_slice(&(-1_i32).to_be_bytes());
        }
    }
    message(stream, b'D', &data);
}

fn resolve_types(stream: &mut TcpStream, sql: &str, types: &mut BTreeMap<String, u32>) {
    let names = sql
        .split("FROM (VALUES (")
        .nth(1)
        .unwrap()
        .split(") lookup_inner")
        .next()
        .unwrap()
        .split('\'')
        .enumerate()
        .filter(|(index, _)| index % 2 == 1)
        .map(|(_, name)| name)
        .collect::<BTreeSet<_>>();
    description(
        stream,
        &[
            ("oid", 26),
            ("pretty_name", 25),
            ("catalog_name", 25),
            ("original_name", 25),
            ("typtype", 18),
            ("typcategory", 18),
            ("typelem", 26),
            ("typbasetype", 26),
            ("rngsubtype", 26),
            ("enum_labels", 1009),
            ("record_attributes", 2287),
        ],
        0,
    );
    for name in names {
        let next = 10_000 + u32::try_from(types.len()).unwrap();
        let oid = *types.entry(name.to_string()).or_insert(next);
        let text = |value: &str| Some(value.as_bytes().to_vec());
        row(
            stream,
            &[
                text(&oid.to_string()),
                text(name),
                text(name),
                text(name),
                text("e"),
                text("E"),
                None,
                None,
                None,
                text("{}"),
                text("{}"),
            ],
        );
    }
    message(stream, b'C', b"SELECT 1\0");
}

fn serve_connection(
    stream: &mut TcpStream,
    state: &Mutex<WireState>,
    changed: &tokio::sync::Notify,
) {
    if !startup(stream) {
        return;
    }
    let mut length = [0_u8; 4];
    let mut statements = BTreeMap::<String, (String, Vec<u8>)>::new();
    let mut portals = BTreeMap::<String, BoundStatement>::new();
    let mut types = BTreeMap::new();
    let mut blocked = false;
    let mut transaction_status = b'I';
    loop {
        let mut tag = [0];
        if stream.read_exact(&mut tag).is_err() {
            break;
        }
        if stream.read_exact(&mut length).is_err() {
            break;
        }
        let mut bytes = vec![0; usize::try_from(i32::from_be_bytes(length) - 4).unwrap()];
        stream.read_exact(&mut bytes).unwrap();
        let mut data = bytes.as_slice();
        if blocked && tag[0] != b'X' {
            continue;
        }
        match tag[0] {
            b'X' => break,
            b'Q' => simple_query(
                stream,
                state,
                &mut data,
                &mut types,
                &mut transaction_status,
                changed,
            ),
            b'P' => {
                let name = cstring(&mut data);
                let sql = cstring(&mut data);
                statements.insert(name, (sql, data.to_vec()));
                message(stream, b'1', &[]);
            }
            b'D' => {
                assert_eq!(data[0], b'S');
                data = &data[1..];
                let name = cstring(&mut data);
                let (sql, parameters) = &statements[&name];
                describe_statement(stream, sql, parameters);
            }
            b'B' => {
                let (portal, binding) = read_binding(&mut data, &statements);
                portals.insert(portal, binding);
                message(stream, b'2', &[]);
            }
            b'E' => {
                let portal = cstring(&mut data);
                let statement = portals[&portal].clone();
                let mut records = state.lock().unwrap();
                blocked = records.stall_delete && statement.sql.starts_with("DELETE FROM public.");
                let fail = records
                    .fail_sql
                    .is_some_and(|prefix| statement.sql.starts_with(prefix));
                records.statements.push(statement.clone());
                drop(records);
                changed.notify_one();
                if fail {
                    message(
                        stream,
                        b'E',
                        b"SERROR\0CXX000\0Mscripted transaction failure\0\0",
                    );
                    transaction_status = b'E';
                    continue;
                }
                if blocked {
                    continue;
                }
                if statement.sql.contains("FROM \"signal\"") {
                    signal_rows(stream, &statement);
                } else if statement.sql.contains("SELECT EXISTS") {
                    row(stream, &[Some(vec![0])]);
                }
                let command = if statement.sql.trim_start().starts_with("SELECT") {
                    "SELECT 0\0"
                } else if statement.sql.starts_with("DELETE") {
                    "DELETE 0\0"
                } else {
                    "INSERT 0 1\0"
                };
                message(stream, b'C', command.as_bytes());
            }
            b'S' => message(stream, b'Z', &[transaction_status]),
            b'C' => {
                message(stream, b'3', &[]);
            }
            b'H' => {}
            other => panic!("unexpected PostgreSQL client message {}", char::from(other)),
        }
    }
}

#[tokio::test]
async fn successful_maintenance_returns_its_connection_to_the_pool() {
    let peer = WireDouble::new();
    let pool = peer.pool().await;
    let owner = TraderId::from("A-001");
    assert!(DatabaseQueries::traders(&pool).await.unwrap().is_empty());
    assert_eq!(
        DatabaseQueries::flush_trader(&pool, &owner).await.unwrap(),
        0
    );
    assert!(DatabaseQueries::traders(&pool).await.unwrap().is_empty());
    assert_eq!(peer.state.lock().unwrap().connections, 1);
    pool.close().await;
}

#[tokio::test]
async fn timeout_discards_the_real_pooled_connection_without_a_late_commit() {
    let peer = WireDouble::new();
    let pool = peer.pool().await;
    peer.state.lock().unwrap().stall_delete = true;
    let owner = TraderId::from("A-001");
    let mut flush = Box::pin(DatabaseQueries::flush_trader(&pool, &owner));
    wait_for_statement(&peer, &mut flush, "DELETE FROM public.").await;
    drop(flush);
    peer.wait_closed().await;
    assert_eq!(pool.num_idle(), 0);
    assert_eq!(pool.size(), 0);
    assert!(
        peer.state
            .lock()
            .unwrap()
            .statements
            .iter()
            .any(|statement| statement.sql.starts_with("DELETE FROM public."))
    );
    assert!(
        !peer
            .state
            .lock()
            .unwrap()
            .statements
            .iter()
            .any(|statement| statement.sql == "COMMIT")
    );
    peer.state.lock().unwrap().stall_delete = false;
    assert!(DatabaseQueries::traders(&pool).await.unwrap().is_empty());
    assert_eq!(peer.state.lock().unwrap().connections, 2);
    pool.close().await;
}

fn assert_bound_owner(statement: &BoundStatement, owner: TraderId) {
    let sql = statement.sql.trim_start();
    let owner_index = if sql.starts_with("INSERT") {
        let columns = sql.split_once('(').unwrap().1.split(')').next().unwrap();
        let columns = columns
            .split(',')
            .map(|column| column.trim().trim_matches('"'))
            .collect::<Vec<_>>();
        if let Some(index) = columns.iter().position(|column| *column == "trader_id") {
            let values = sql
                .split_once("VALUES")
                .unwrap()
                .1
                .trim_start()
                .strip_prefix('(')
                .unwrap();
            let parameter = values
                .split(',')
                .nth(index)
                .unwrap()
                .trim()
                .strip_prefix('$')
                .unwrap();
            parameter
                .chars()
                .take_while(char::is_ascii_digit)
                .collect::<String>()
                .parse::<usize>()
                .unwrap()
                - 1
        } else {
            assert!(
                sql.starts_with("INSERT INTO public.trader")
                    || sql.starts_with("INSERT INTO \"trader\""),
                "{sql}"
            );
            0
        }
    } else {
        assert!(sql.contains("WHERE trader_id = $1"), "{sql}");
        0
    };
    assert_eq!(
        statement.values[owner_index].as_deref(),
        Some(owner.as_str().as_bytes()),
        "{sql}"
    );
}

async fn exercise_reads(pool: &PgPool, owner: &TraderId, peer: &WireDouble) {
    let instrument = currency_pair_ethusdt().id;
    let order = ClientOrderId::from("O-SAME");
    let position = PositionId::from("P-SAME");
    let account = AccountId::from("SIM-001");
    macro_rules! read {
        ($call:expr) => {{
            let before = peer.state.lock().unwrap().statements.len();
            $call.await.unwrap();
            let records = peer.state.lock().unwrap();
            let bindings = records.statements[before..]
                .iter()
                .filter(|statement| !statement.values.is_empty())
                .cloned()
                .collect::<Vec<_>>();
            drop(records);
            assert!(!bindings.is_empty(), stringify!($call));
            for statement in bindings {
                assert_bound_owner(&statement, *owner);
            }
        }};
    }
    read!(DatabaseQueries::load_currencies(pool, owner));
    read!(DatabaseQueries::load_currency(pool, owner, "USD"));
    read!(DatabaseQueries::load_instruments(pool, owner));
    read!(DatabaseQueries::load_instrument(pool, owner, &instrument));
    read!(DatabaseQueries::load_order_snapshot(pool, owner, &order));
    read!(DatabaseQueries::load_position_snapshot(
        pool, owner, &position
    ));
    read!(DatabaseQueries::check_if_order_initialized_exists(
        pool, owner, order
    ));
    read!(DatabaseQueries::check_if_account_event_exists(
        pool, owner, account
    ));
    read!(DatabaseQueries::load_order_events(pool, owner, &order));
    read!(DatabaseQueries::load_order(pool, owner, &order));
    read!(DatabaseQueries::load_orders(pool, owner));
    read!(DatabaseQueries::load_position_events(
        pool, owner, &position
    ));
    read!(DatabaseQueries::load_position(pool, owner, &position));
    read!(DatabaseQueries::load_positions(pool, owner));
    read!(DatabaseQueries::load_account_events(pool, owner, &account));
    read!(DatabaseQueries::load_account(pool, owner, &account));
    read!(DatabaseQueries::load_accounts(pool, owner));
    read!(DatabaseQueries::load_trades(pool, owner, &instrument));
    read!(DatabaseQueries::load_quotes(pool, owner, &instrument));
    read!(DatabaseQueries::load_bars(pool, owner, &instrument));
    read!(DatabaseQueries::load_distinct_order_event_client_ids(
        pool, owner
    ));
    read!(DatabaseQueries::load_index_order_position(pool, owner));
    read!(DatabaseQueries::load_signals(pool, owner, "same"));
    read!(DatabaseQueries::load_custom_data(
        pool,
        owner,
        &DataType::new("StubCustomData", None, None)
    ));
    read!(DatabaseQueries::load_custom_data(
        pool,
        owner,
        &DataType::new("StubCustomData", None, Some("same".into()))
    ));
}

#[tokio::test]
async fn production_read_methods_bind_each_requested_owner_with_equal_local_ids() {
    let peer = WireDouble::new();
    let pool = peer.pool().await;
    for owner in ["A-001", "B-001"] {
        exercise_reads(&pool, &TraderId::from(owner), &peer).await;
    }
    pool.close().await;
}

async fn exercise_writes(
    pool: &PgPool,
    owner: &TraderId,
    payload_owner: &TraderId,
    peer: &WireDouble,
) {
    let (order, fill, position) = write_payloads(*payload_owner);
    macro_rules! write {
        ($call:expr) => {{
            let before = peer.state.lock().unwrap().statements.len();
            $call.await.unwrap();
            let records = peer.state.lock().unwrap();
            let bindings = records.statements[before..]
                .iter()
                .filter(|statement| !statement.values.is_empty())
                .cloned()
                .collect::<Vec<_>>();
            drop(records);
            assert!(!bindings.is_empty(), stringify!($call));
            for statement in bindings {
                let sql = statement.sql.trim_start();
                let payload = [
                    "order",
                    "order_event",
                    "position",
                    "position_event",
                    "trader",
                ]
                .iter()
                .any(|table| sql.starts_with(&format!("INSERT INTO \"{table}\"")));
                assert_bound_owner(&statement, if payload { *payload_owner } else { *owner });
            }
        }};
    }
    write!(DatabaseQueries::add_currency(pool, owner, Currency::USD()));
    write!(DatabaseQueries::add_instrument(
        pool,
        owner,
        "CurrencyPair",
        Box::new(currency_pair_ethusdt())
    ));
    write!(DatabaseQueries::add_account(
        pool,
        owner,
        false,
        cash_account_state_million_usd("1000000 USD", "0 USD", "1000000 USD")
    ));
    write!(DatabaseQueries::add_order(
        pool,
        owner,
        order.init_event().clone(),
        None
    ));
    write!(DatabaseQueries::add_order_event(
        pool,
        owner,
        Box::new(order.init_event().clone()),
        None
    ));
    write!(DatabaseQueries::add_order_snapshot(
        pool,
        owner,
        OrderSnapshot::from(order.clone())
    ));
    write!(DatabaseQueries::add_position(
        pool,
        owner,
        position.id,
        &fill
    ));
    write!(DatabaseQueries::update_position(pool, owner, &fill));
    write!(DatabaseQueries::add_position_event(pool, owner, &fill));
    write!(DatabaseQueries::add_position_snapshot(
        pool,
        owner,
        PositionSnapshot::from(&position, None)
    ));
    write!(DatabaseQueries::add_trade(
        pool,
        owner,
        &stub_trade_ethusdt_buyer()
    ));
    write!(DatabaseQueries::add_quote(
        pool,
        owner,
        &quote_ethusdt_binance()
    ));
    write!(DatabaseQueries::add_bar(pool, owner, &stub_bar()));
    write!(DatabaseQueries::index_order_position(
        pool,
        owner,
        order.client_order_id(),
        position.id
    ));
    write!(DatabaseQueries::add_signal(
        pool,
        owner,
        &nautilus_common::signal::Signal::new("same".into(), "1".into(), 0.into(), 0.into())
    ));
    write!(DatabaseQueries::add_custom_data(
        pool,
        owner,
        &stub_custom_data(1, 42, None, None)
    ));
}

#[tokio::test]
async fn production_writes_bind_payload_owners_and_adapter_owners_without_rewriting() {
    let peer = WireDouble::new();
    let pool = peer.pool().await;
    for owner in ["A-001", "B-001"] {
        exercise_writes(&pool, &TraderId::from(owner), &TraderId::from(owner), &peer).await;
    }
    pool.close().await;
}

#[tokio::test]
async fn payload_bindings_preserve_the_logical_owner_in_all_four_owned_tables() {
    let peer = WireDouble::new();
    let pool = peer.pool().await;
    exercise_writes(
        &pool,
        &TraderId::from("A-001"),
        &TraderId::from("B-001"),
        &peer,
    )
    .await;
    pool.close().await;
}

#[tokio::test]
async fn new_transaction_steps_report_the_table_for_begin_metadata_and_commit_failures() {
    for prefix in ["BEGIN", "INSERT INTO public.trader", "COMMIT"] {
        let peer = WireDouble::new();
        let pool = peer.pool().await;
        peer.state.lock().unwrap().fail_sql = Some(prefix);
        let error = DatabaseQueries::add_currency(&pool, &TraderId::from("A-001"), Currency::USD())
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("currency table"), "{error}");
        assert!(error.contains("scripted transaction failure"), "{error}");
        pool.close().await;
    }
}

fn simple_query(
    stream: &mut TcpStream,
    state: &Mutex<WireState>,
    data: &mut &[u8],
    types: &mut BTreeMap<String, u32>,
    transaction_status: &mut u8,
    changed: &tokio::sync::Notify,
) {
    let sql = cstring(data);
    if sql.trim_end_matches(';') == "BEGIN" {
        *transaction_status = b'T';
    }
    if matches!(sql.trim_end_matches(';'), "COMMIT" | "ROLLBACK") {
        *transaction_status = b'I';
    }
    state.lock().unwrap().statements.push(BoundStatement {
        sql: sql.clone(),
        values: Vec::new(),
    });
    changed.notify_one();
    if state
        .lock()
        .unwrap()
        .fail_sql
        .is_some_and(|prefix| sql.starts_with(prefix))
    {
        message(
            stream,
            b'E',
            b"SERROR\0CXX000\0Mscripted transaction failure\0\0",
        );
        message(stream, b'Z', b"E");
        return;
    }
    if sql.starts_with("SELECT pg_type.oid") {
        resolve_types(stream, &sql, types);
    } else if sql.trim_start().starts_with("SELECT") {
        message(stream, b'C', b"SELECT 0\0");
    } else {
        message(
            stream,
            b'C',
            format!("{}\0", sql.split_whitespace().next().unwrap()).as_bytes(),
        );
    }
    message(stream, b'Z', &[*transaction_status]);
}

fn read_binding(
    data: &mut &[u8],
    statements: &BTreeMap<String, (String, Vec<u8>)>,
) -> (String, BoundStatement) {
    let portal = cstring(data);
    let statement = cstring(data);
    let formats = usize::try_from(i16_value(data)).unwrap();
    *data = &data[formats * 2..];
    let count = i16_value(data);
    let mut values = Vec::new();
    for _ in 0..count {
        let size = i32_value(data);
        if size == -1 {
            values.push(None);
        } else {
            let size = usize::try_from(size).unwrap();
            values.push(Some(data[..size].to_vec()));
            *data = &data[size..];
        }
    }

    (
        portal,
        BoundStatement {
            sql: statements[&statement].0.clone(),
            values,
        },
    )
}

fn write_payloads(
    payload_owner: TraderId,
) -> (
    nautilus_model::orders::OrderAny,
    nautilus_model::events::OrderFilled,
    Position,
) {
    let instrument = InstrumentAny::CurrencyPair(currency_pair_ethusdt());
    let order = OrderTestBuilder::new(OrderType::Market)
        .trader_id(payload_owner)
        .instrument_id(instrument.id())
        .client_order_id(ClientOrderId::from("O-SAME"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from("1.0"))
        .build();
    let fill: nautilus_model::events::OrderFilled = TestOrderEventStubs::filled(
        &order,
        &instrument,
        None,
        Some(PositionId::from("P-SAME")),
        Some(Price::from("100.0")),
        Some(Quantity::from("1.0")),
        None,
        None,
        None,
        Some(AccountId::from("SIM-001")),
    )
    .into();
    let position = Position::new(&instrument, fill.clone());
    (order, fill, position)
}

fn startup(stream: &mut TcpStream) -> bool {
    let mut length = [0_u8; 4];
    if stream.read_exact(&mut length).is_err() {
        return false;
    }
    let mut startup = vec![0; usize::try_from(i32::from_be_bytes(length) - 4).unwrap()];
    stream.read_exact(&mut startup).unwrap();
    message(stream, b'R', &0_i32.to_be_bytes());
    message(stream, b'K', &[0, 0, 0, 1, 0, 0, 0, 2]);
    message(stream, b'S', b"server_version\x0016.0\0");
    message(stream, b'S', b"client_encoding\0UTF8\0");
    message(stream, b'Z', b"I");
    true
}

fn signal_rows(stream: &mut TcpStream, statement: &BoundStatement) {
    for (owner, value) in [("A-001", "first"), ("B-001", "second")] {
        if !statement.sql.contains("WHERE trader_id = $1")
            || statement.values[0].as_deref() == Some(owner.as_bytes())
        {
            row(
                stream,
                &[
                    Some(b"same".to_vec()),
                    Some(value.as_bytes().to_vec()),
                    Some(b"1".to_vec()),
                    Some(b"1".to_vec()),
                ],
            );
        }
    }
}

#[tokio::test]
async fn read_results_isolate_equal_local_ids_using_the_production_owner_binding() {
    let peer = WireDouble::new();
    let pool = peer.pool().await;
    for (owner, expected) in [("A-001", "first"), ("B-001", "second")] {
        let rows = DatabaseQueries::load_signals(&pool, &TraderId::from(owner), "same")
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].value, expected);
    }
    pool.close().await;
}

fn describe_statement(stream: &mut TcpStream, sql: &str, parameters: &[u8]) {
    message(stream, b't', parameters);
    if sql.contains("FROM \"signal\"") {
        description(
            stream,
            &[
                ("name", 25),
                ("value", 25),
                ("ts_event", 25),
                ("ts_init", 25),
            ],
            0,
        );
    } else if sql.contains("SELECT EXISTS") {
        description(stream, &[("exists", 16)], 0);
    } else {
        message(stream, b'n', &[]);
    }
}

async fn wait_for_statement<F: std::future::Future<Output = anyhow::Result<u64>>>(
    peer: &WireDouble,
    operation: &mut std::pin::Pin<Box<F>>,
    prefix: &str,
) {
    let received = async {
        loop {
            let notified = peer.changed.notified();
            if peer
                .state
                .lock()
                .unwrap()
                .statements
                .iter()
                .any(|statement| statement.sql.starts_with(prefix))
            {
                break;
            }
            notified.await;
        }
    };
    tokio::select! {
        biased;
        result = tokio::time::timeout(Duration::from_secs(2), received) => result.unwrap(),
        result = operation => panic!("flush returned before observing {prefix}: {result:?}"),
    }
}

#[tokio::test]
async fn failed_rollback_after_delete_or_commit_error_discards_the_connection() {
    for prefix in ["DELETE FROM public.", "COMMIT"] {
        let peer = WireDouble::new();
        let pool = peer.pool().await;
        peer.state.lock().unwrap().fail_sql = Some(prefix);
        let owner = TraderId::from("A-001");
        let mut flush = Box::pin(DatabaseQueries::flush_trader(&pool, &owner));
        wait_for_statement(&peer, &mut flush, prefix).await;
        peer.state.lock().unwrap().fail_sql = Some("ROLLBACK");
        let error = tokio::time::timeout(Duration::from_secs(2), flush)
            .await
            .unwrap()
            .unwrap_err()
            .to_string();
        assert!(error.contains("scripted transaction failure"), "{error}");
        assert!(error.contains("rollback failed"), "{error}");
        peer.wait_closed().await;
        assert_eq!(pool.num_idle(), 0);
        assert_eq!(pool.size(), 0);
        pool.close().await;
    }
}

#[tokio::test]
async fn unobserved_commit_reply_discards_the_connection_without_claiming_a_count() {
    let peer = WireDouble::new();
    let pool = peer.pool().await;
    let owner = TraderId::from("A-001");
    let mut flush = Box::pin(DatabaseQueries::flush_trader(&pool, &owner));
    wait_for_statement(&peer, &mut flush, "COMMIT").await;
    drop(flush);
    peer.wait_closed().await;
    assert_eq!(pool.num_idle(), 0);
    assert_eq!(pool.size(), 0);
    assert!(
        !peer
            .state
            .lock()
            .unwrap()
            .statements
            .iter()
            .any(|statement| statement.sql == "ROLLBACK")
    );
    pool.close().await;
}
