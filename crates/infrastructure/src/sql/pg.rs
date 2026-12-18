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

use std::collections::{BTreeMap, BTreeSet};

use derive_builder::Builder;
use nautilus_model::identifiers::TraderId;
use regex::Regex;
use serde::{Deserialize, Serialize};
use sqlx::{
    AssertSqlSafe, ConnectOptions, PgPool,
    postgres::{PgConnectOptions, PgConnection},
};

fn validate_sql_identifier(value: &str, label: &str) -> anyhow::Result<()> {
    if value.is_empty() {
        anyhow::bail!("{label} must not be empty");
    }

    if !value.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        anyhow::bail!(
            "{label} contains invalid characters (only alphanumeric and underscore allowed): {value}"
        );
    }
    Ok(())
}

fn escape_sql_string(value: &str) -> String {
    value.replace('\'', "''")
}

#[derive(Debug, Clone, Serialize, Deserialize, Builder)]
#[serde(deny_unknown_fields)]
#[builder(default)]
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
#[allow(
    clippy::unsafe_derive_deserialize,
    reason = "config type deserializes plain field values; unsafe PyO3 methods are unrelated"
)]
pub struct PostgresConnectOptions {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    pub database: String,
}

impl PostgresConnectOptions {
    /// Creates a new [`PostgresConnectOptions`] instance.
    #[must_use]
    pub const fn new(
        host: String,
        port: u16,
        username: String,
        password: String,
        database: String,
    ) -> Self {
        Self {
            host,
            port,
            username,
            password,
            database,
        }
    }

    #[must_use]
    pub fn connection_string(&self) -> String {
        format!(
            "postgres://{username}:{password}@{host}:{port}/{database}",
            username = self.username,
            password = self.password,
            host = self.host,
            port = self.port,
            database = self.database
        )
    }

    /// Returns the connection string with the password masked for safe logging.
    #[must_use]
    pub fn connection_string_masked(&self) -> String {
        format!(
            "postgres://{username}:***@{host}:{port}/{database}",
            username = self.username,
            host = self.host,
            port = self.port,
            database = self.database
        )
    }

    #[must_use]
    pub fn default_administrator() -> Self {
        Self::new(
            String::from("localhost"),
            5432,
            String::from("nautilus"),
            String::from("pass"),
            String::from("nautilus"),
        )
    }
}

impl Default for PostgresConnectOptions {
    fn default() -> Self {
        Self::new(
            String::from("localhost"),
            5432,
            String::from("nautilus"),
            String::from("pass"),
            String::from("nautilus"),
        )
    }
}

impl From<PostgresConnectOptions> for PgConnectOptions {
    fn from(opt: PostgresConnectOptions) -> Self {
        Self::new()
            .host(opt.host.as_str())
            .port(opt.port)
            .username(opt.username.as_str())
            .password(opt.password.as_str())
            .database(opt.database.as_str())
            .disable_statement_logging()
    }
}

/// Constructs `PostgresConnectOptions` by merging provided arguments, environment variables, and defaults.
///
/// # Panics
///
/// Panics if an environment variable for port cannot be parsed into a `u16`.
#[must_use]
pub fn get_postgres_connect_options(
    host: Option<String>,
    port: Option<u16>,
    username: Option<String>,
    password: Option<String>,
    database: Option<String>,
) -> PostgresConnectOptions {
    let defaults = PostgresConnectOptions::default_administrator();
    let host = host
        .or_else(|| std::env::var("POSTGRES_HOST").ok())
        .unwrap_or(defaults.host);
    let port = port
        .or_else(|| {
            std::env::var("POSTGRES_PORT")
                .map(|port| port.parse::<u16>().unwrap())
                .ok()
        })
        .unwrap_or(defaults.port);
    let username = username
        .or_else(|| std::env::var("POSTGRES_USERNAME").ok())
        .unwrap_or(defaults.username);
    let database = database
        .or_else(|| std::env::var("POSTGRES_DATABASE").ok())
        .unwrap_or(defaults.database);
    let password = password
        .or_else(|| std::env::var("POSTGRES_PASSWORD").ok())
        .unwrap_or(defaults.password);
    PostgresConnectOptions::new(host, port, username, password, database)
}

/// Connects to a Postgres database with the provided connection `options` returning a connection pool.
///
/// # Errors
///
/// Returns an error if establishing the database connection fails.
pub async fn connect_pg(options: PgConnectOptions) -> anyhow::Result<PgPool> {
    Ok(PgPool::connect_with(options).await?)
}

/// Scans the current working directory for the `nautilus_trader` repository
/// and constructs the path to the SQL schema directory.
///
/// # Errors
///
/// Returns an error if the `SCHEMA_DIR` environment variable is not set and the repository
/// cannot be located in the current directory path.
///
/// # Panics
///
/// Panics if the current working directory cannot be determined or contains invalid UTF-8.
fn get_schema_dir() -> anyhow::Result<String> {
    std::env::var("SCHEMA_DIR").or_else(|_| {
        let nautilus_git_repo_name = "nautilus_trader";
        let binding = std::env::current_dir().unwrap();
        let current_dir = binding.to_str().unwrap();
        match current_dir.find(nautilus_git_repo_name){
            Some(index) => {
                let schema_path = current_dir[0..index + nautilus_git_repo_name.len()].to_string() + "/schema/sql";
                Ok(schema_path)
            }
            None => anyhow::bail!("Could not calculate schema dir from current directory path or SCHEMA_DIR env variable")
        }
    })
}

/// Initializes the Postgres database by creating schema, roles, and executing SQL files from `schema_dir`.
///
/// # Errors
///
/// Returns an error if any SQL execution or file system operation fails.
///
/// # Panics
///
/// Panics if `schema_dir` is missing and cannot be determined or if other unwraps fail.
pub async fn init_postgres(
    pg: &PgPool,
    database: String,
    password: String,
    schema_dir: Option<String>,
) -> anyhow::Result<()> {
    log::info!("Initializing Postgres database with target permissions and schema");

    validate_sql_identifier(&database, "database")?;
    let mut connection = pg.acquire().await?;

    // Create public schema
    match sqlx::query("CREATE SCHEMA IF NOT EXISTS public;")
        .execute(&mut *connection)
        .await
    {
        Ok(_) => log::info!("Schema public created successfully"),
        Err(e) => log::error!("Error creating schema public: {e:?}"),
    }

    // Create role if not exists
    let escaped_password = escape_sql_string(&password);
    match sqlx::query(AssertSqlSafe(format!(
        "CREATE ROLE {database} PASSWORD '{escaped_password}' LOGIN;"
    )))
    .execute(&mut *connection)
    .await
    {
        Ok(_) => log::info!("Role {database} created successfully"),
        Err(e) => {
            if e.to_string().contains("already exists") {
                log::info!("Role {database} already exists");
            } else {
                log::error!("Error creating role {database}: {e:?}");
            }
        }
    }

    let schema_dir = schema_dir.unwrap_or_else(|| get_schema_dir().unwrap());
    assign_schema_ownership(&mut connection, &database).await?;
    sqlx::query(AssertSqlSafe(format!(
        "ALTER DATABASE {database} OWNER TO {database};"
    )))
    .execute(&mut *connection)
    .await?;
    sqlx::query(AssertSqlSafe(format!(
        "ALTER SCHEMA public OWNER TO {database};"
    )))
    .execute(&mut *connection)
    .await?;
    execute_schema_as_role(&mut connection, &database, &schema_dir).await?;
    super::cache::check_schema_migrated(pg).await?;

    // Grant connect
    match sqlx::query(AssertSqlSafe(format!(
        "GRANT CONNECT ON DATABASE {database} TO {database};"
    )))
    .execute(&mut *connection)
    .await
    {
        Ok(_) => log::info!("Connect privileges granted to role {database}"),
        Err(e) => log::error!("Error granting connect privileges to role {database}: {e:?}"),
    }

    // Grant all schema privileges to the role
    match sqlx::query(AssertSqlSafe(format!(
        "GRANT ALL PRIVILEGES ON SCHEMA public TO {database};"
    )))
    .execute(&mut *connection)
    .await
    {
        Ok(_) => log::info!("All schema privileges granted to role {database}"),
        Err(e) => log::error!("Error granting all privileges to role {database}: {e:?}"),
    }

    // Grant all table privileges to the role
    match sqlx::query(AssertSqlSafe(format!(
        "GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO {database};"
    )))
    .execute(&mut *connection)
    .await
    {
        Ok(_) => log::info!("All tables privileges granted to role {database}"),
        Err(e) => log::error!("Error granting all privileges to role {database}: {e:?}"),
    }

    // Grant all sequence privileges to the role
    match sqlx::query(AssertSqlSafe(format!(
        "GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO {database};"
    )))
    .execute(&mut *connection)
    .await
    {
        Ok(_) => log::info!("All sequences privileges granted to role {database}"),
        Err(e) => log::error!("Error granting all privileges to role {database}: {e:?}"),
    }

    // Grant all function privileges to the role
    match sqlx::query(AssertSqlSafe(format!(
        "GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO {database};"
    )))
    .execute(&mut *connection)
    .await
    {
        Ok(_) => log::info!("All functions privileges granted to role {database}"),
        Err(e) => log::error!("Error granting all privileges to role {database}: {e:?}"),
    }

    Ok(())
}

#[expect(
    clippy::too_many_lines,
    reason = "The catalog query stays intact as one ownership migration boundary"
)]
async fn assign_schema_ownership(
    connection: &mut PgConnection,
    database: &str,
) -> anyhow::Result<()> {
    let statements: Vec<String> = sqlx::query_scalar(
        "
        SELECT statement
        FROM (
            SELECT
                1 AS object_order,
                CASE c.relkind
                    WHEN 'S' THEN format(
                        'ALTER SEQUENCE %I.%I OWNER TO %I',
                        n.nspname,
                        c.relname,
                        $1
                    )
                    WHEN 'v' THEN format(
                        'ALTER VIEW %I.%I OWNER TO %I',
                        n.nspname,
                        c.relname,
                        $1
                    )
                    WHEN 'm' THEN format(
                        'ALTER MATERIALIZED VIEW %I.%I OWNER TO %I',
                        n.nspname,
                        c.relname,
                        $1
                    )
                    WHEN 'f' THEN format(
                        'ALTER FOREIGN TABLE %I.%I OWNER TO %I',
                        n.nspname,
                        c.relname,
                        $1
                    )
                    ELSE format(
                        'ALTER TABLE %I.%I OWNER TO %I',
                        n.nspname,
                        c.relname,
                        $1
                    )
                END AS statement
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'public'
              AND c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f')
              AND (
                  c.relkind <> 'S'
                  OR NOT EXISTS (
                      SELECT 1
                      FROM pg_depend d
                      WHERE d.classid = 'pg_class'::regclass
                        AND d.objid = c.oid
                        AND d.refclassid = 'pg_class'::regclass
                        AND d.deptype IN ('a', 'i')
                  )
              )

            UNION ALL

            SELECT
                2 AS object_order,
                format(
                    'ALTER %s %I.%I(%s) OWNER TO %I',
                    CASE p.prokind WHEN 'p' THEN 'PROCEDURE' ELSE 'FUNCTION' END,
                    n.nspname,
                    p.proname,
                    pg_get_function_identity_arguments(p.oid),
                    $1
                ) AS statement
            FROM pg_proc p
            JOIN pg_namespace n ON n.oid = p.pronamespace
            WHERE n.nspname = 'public'
              AND p.prokind IN ('f', 'p', 'w')

            UNION ALL

            SELECT
                3 AS object_order,
                CASE t.typtype
                    WHEN 'd' THEN format(
                        'ALTER DOMAIN %I.%I OWNER TO %I',
                        n.nspname,
                        t.typname,
                        $1
                    )
                    ELSE format(
                        'ALTER TYPE %I.%I OWNER TO %I',
                        n.nspname,
                        t.typname,
                        $1
                    )
                END AS statement
            FROM pg_type t
            JOIN pg_namespace n ON n.oid = t.typnamespace
            WHERE n.nspname = 'public'
              AND t.typtype IN ('d', 'e')
        ) objects
        ORDER BY object_order, statement
        ",
    )
    .bind(database)
    .fetch_all(&mut *connection)
    .await?;

    for statement in statements {
        sqlx::query(AssertSqlSafe(statement))
            .execute(&mut *connection)
            .await?;
    }

    Ok(())
}

async fn execute_schema_as_role(
    connection: &mut PgConnection,
    database: &str,
    schema_dir: &str,
) -> anyhow::Result<()> {
    sqlx::query(AssertSqlSafe(format!("SET ROLE {database};")))
        .execute(&mut *connection)
        .await?;

    let result = async {
        let sql_files = ["types.sql", "functions.sql", "partitions.sql", "tables.sql"];
        let plpgsql_regex =
            Regex::new(r"\$\$ LANGUAGE plpgsql(?:[ \t\r\n]+SECURITY[ \t\r\n]+DEFINER)?;")?;

        for file_name in sql_files {
            log::info!("Executing schema file: {file_name:?}");
            let file_path = format!("{schema_dir}/{file_name}");
            let sql_content = std::fs::read_to_string(&file_path)?;
            let sql_statements = match file_name {
                "functions.sql" | "partitions.sql" => {
                    let mut statements = Vec::new();
                    let mut last_end = 0;

                    for mat in plpgsql_regex.find_iter(&sql_content) {
                        let statement = sql_content[last_end..mat.end()].to_string();
                        if !statement.trim().is_empty() {
                            statements.push(statement);
                        }
                        last_end = mat.end();
                    }
                    statements
                }
                _ => split_sql_statements(&sql_content),
            };

            for sql_statement in sql_statements {
                if let Err(e) = sqlx::query(AssertSqlSafe(sql_statement.as_str()))
                    .execute(&mut *connection)
                    .await
                {
                    if e.to_string().contains("already exists") {
                        log::info!("Already exists error on statement, skipping");
                    } else {
                        anyhow::bail!(
                            "Error executing statement {sql_statement} with error: {e:?}"
                        );
                    }
                }
            }
        }

        Ok(())
    }
    .await;

    let reset_result = sqlx::query("RESET ROLE;").execute(connection).await;
    match (result, reset_result) {
        (Err(e), Err(reset_error)) => {
            log::error!("Error resetting Postgres role after schema failure: {reset_error:?}");
            Err(e)
        }
        (Err(e), Ok(_)) => Err(e),
        (Ok(()), Err(e)) => Err(e.into()),
        (Ok(()), Ok(_)) => Ok(()),
    }
}

// Splits semicolon-delimited SQL into individual statements.
//
// Skips `--` line comments and respects single-quoted string literals and `$$` dollar-quoted
// bodies, so a semicolon inside a comment, string literal, or `DO` block does not split a
// statement. Tagged `$tag$` quoting is not recognised; keep the schema files on bare `$$`.
// Used for the plain DDL schema files; the PL/pgSQL files are split separately on their
// function terminators.
fn split_sql_statements(sql: &str) -> Vec<String> {
    let mut statements = Vec::new();
    let mut current = String::new();
    let mut chars = sql.chars().peekable();
    let mut in_string = false;
    let mut in_dollar_quote = false;

    while let Some(c) = chars.next() {
        match c {
            '\'' if !in_dollar_quote => {
                // A `''` escape toggles twice, leaving the state unchanged, which is correct
                in_string = !in_string;
                current.push(c);
            }

            '$' if !in_string && chars.peek() == Some(&'$') => {
                chars.next();
                in_dollar_quote = !in_dollar_quote;
                current.push_str("$$");
            }

            '-' if !in_string && !in_dollar_quote && chars.peek() == Some(&'-') => {
                for next in chars.by_ref() {
                    if next == '\n' {
                        current.push('\n');
                        break;
                    }
                }
            }

            ';' if !in_string && !in_dollar_quote => {
                let trimmed = current.trim();
                if !trimmed.is_empty() {
                    statements.push(format!("{trimmed};"));
                }
                current.clear();
            }
            _ => current.push(c),
        }
    }

    let trimmed = current.trim();
    if !trimmed.is_empty() {
        statements.push(format!("{trimmed};"));
    }

    statements
}

async fn check_legacy_general(connection: &mut PgConnection) -> anyhow::Result<()> {
    let columns: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT column_name::text,data_type::text,is_nullable::text
         FROM information_schema.columns
         WHERE table_schema='public' AND table_name='general'
         ORDER BY ordinal_position",
    )
    .fetch_all(&mut *connection)
    .await?;
    let key: Vec<String> = sqlx::query_scalar(
        "SELECT a.attname::text FROM pg_constraint c
         JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=ANY(c.conkey)
         WHERE c.conrelid=to_regclass('public.general')
           AND c.contype='p' AND c.conname='general_pkey'
         ORDER BY array_position(c.conkey,a.attnum)",
    )
    .fetch_all(connection)
    .await?;
    validate_legacy_general_shape(&columns, &key)
}

fn validate_legacy_general_shape(
    columns: &[(String, String, String)],
    key: &[String],
) -> anyhow::Result<()> {
    if columns.is_empty() {
        anyhow::bail!("general table is missing: run `nautilus database init`");
    }
    let legacy = [
        ("id".to_string(), "text".to_string(), "NO".to_string()),
        ("value".to_string(), "bytea".to_string(), "NO".to_string()),
    ];

    if columns.iter().any(|(name, _, _)| name == "trader_id") {
        let mut owned = legacy.to_vec();
        owned.push((
            "trader_id".to_string(),
            "text".to_string(),
            "NO".to_string(),
        ));

        if columns.len() == owned.len()
            && owned.iter().all(|column| columns.contains(column))
            && key == ["trader_id", "id"]
        {
            anyhow::bail!("general table is already migrated");
        }
        anyhow::bail!("general table has a partial ownership schema");
    }

    if columns != legacy || key != ["id"] {
        anyhow::bail!("general table does not have the st.45 legacy schema");
    }
    Ok(())
}

/// Assigns every legacy general document an explicit owner in one transaction.
///
/// # Errors
///
/// Rejects non-legacy schemas and incomplete or extra manifest entries.
pub async fn migrate_general_owners(
    connection: &mut PgConnection,
    owners: &[(String, TraderId)],
) -> anyhow::Result<()> {
    migrate_general_owners_on(connection, owners).await
}

#[async_trait::async_trait]
trait GeneralMigrationConnection {
    async fn check_legacy(&mut self) -> anyhow::Result<()>;
    async fn execute_migration(
        &mut self,
        statement: &str,
        manifest: Option<&str>,
    ) -> anyhow::Result<()>;
}

#[async_trait::async_trait]
impl GeneralMigrationConnection for PgConnection {
    async fn check_legacy(&mut self) -> anyhow::Result<()> {
        check_legacy_general(self).await
    }

    async fn execute_migration(
        &mut self,
        statement: &str,
        manifest: Option<&str>,
    ) -> anyhow::Result<()> {
        let mut query = sqlx::query(AssertSqlSafe(statement));
        if let Some(manifest) = manifest {
            query = query.bind(manifest);
        }
        query.execute(self).await?;
        Ok(())
    }
}

async fn migrate_general_owners_on(
    connection: &mut impl GeneralMigrationConnection,
    owners: &[(String, TraderId)],
) -> anyhow::Result<()> {
    connection.check_legacy().await?;
    let manifest = owners
        .iter()
        .map(|(key, trader_id)| serde_json::json!({"key": key, "trader_id": trader_id.as_str()}))
        .collect::<Vec<_>>();
    let manifest = serde_json::to_string(&manifest)?;
    let statements = split_sql_statements(include_str!(
        "../../../../schema/sql/migrations/20261217_general_owners.sql"
    ));
    connection.execute_migration("BEGIN;", None).await?;
    let result = async {
        for statement in statements.iter().skip(1) {
            let parameter = statement
                .starts_with("INSERT INTO general_owner_map")
                .then_some(manifest.as_str());
            connection.execute_migration(statement, parameter).await?;
            if statement.starts_with("LOCK TABLE") {
                connection.check_legacy().await?;
            }
        }
        anyhow::Ok(())
    }
    .await;

    if let Err(e) = result {
        let original = e;

        if let Err(e) = connection.execute_migration("ROLLBACK;", None).await {
            anyhow::bail!("{original:#}; rollback failed: {e}");
        }
        return Err(original);
    }
    Ok(())
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheOwnerAssignment {
    pub table: String,
    pub key: String,
    pub traders: Vec<String>,
}

type CacheTableShape = (String, Option<String>, String, Vec<String>, String);
type ExpectedCacheTable = (
    &'static str,
    Option<&'static str>,
    &'static str,
    &'static [&'static str],
);

const LEGACY_CACHE_TABLES: &[ExpectedCacheTable] = &[
    ("general", Some("text:NO"), "trader_id,id", &[]),
    ("trader", None, "id", &[]),
    ("account", None, "id", &[]),
    ("client", None, "id", &[]),
    ("strategy", None, "id", &[]),
    ("currency", None, "id", &[]),
    (
        "instrument",
        None,
        "id",
        &[
            "base_currency->currency(id):a",
            "quote_currency->currency(id):a",
            "settlement_currency->currency(id):a",
        ],
    ),
    (
        "order",
        Some("text:YES"),
        "id",
        &["instrument_id->instrument(id):c", "trader_id->trader(id):c"],
    ),
    (
        "order_event",
        Some("text:YES"),
        "id",
        &[
            "client_id->client(id):c",
            "currency->currency(id):a",
            "instrument_id->instrument(id):c",
            "trader_id->trader(id):c",
        ],
    ),
    ("order_position_index", None, "client_order_id", &[]),
    (
        "position_event",
        Some("text:YES"),
        "event_sequence",
        &[
            "currency->currency(id):a",
            "instrument_id->instrument(id):c",
            "trader_id->trader(id):c",
        ],
    ),
    (
        "position",
        Some("text:YES"),
        "id",
        &["instrument_id->instrument(id):c", "trader_id->trader(id):c"],
    ),
    (
        "account_event",
        None,
        "id",
        &["account_id->account(id):c", "base_currency->currency(id):a"],
    ),
    ("trade", None, "id", &["instrument_id->instrument(id):c"]),
    ("quote", None, "id", &["instrument_id->instrument(id):c"]),
    ("bar", None, "id", &["instrument_id->instrument(id):c"]),
    ("signal", None, "id", &[]),
    ("custom", None, "id", &[]),
];
const OWNED_CACHE_TABLES: &[ExpectedCacheTable] = &[
    ("general", Some("text:NO"), "trader_id,id", &[]),
    ("trader", None, "id", &[]),
    (
        "account",
        Some("text:NO"),
        "trader_id,id",
        &["trader_id->trader(id):c"],
    ),
    (
        "client",
        Some("text:NO"),
        "trader_id,id",
        &["trader_id->trader(id):c"],
    ),
    (
        "strategy",
        Some("text:NO"),
        "trader_id,id",
        &["trader_id->trader(id):c"],
    ),
    (
        "currency",
        Some("text:NO"),
        "trader_id,id",
        &["trader_id->trader(id):c"],
    ),
    (
        "instrument",
        Some("text:NO"),
        "trader_id,id",
        &[
            "trader_id,base_currency->currency(trader_id,id):a",
            "trader_id,quote_currency->currency(trader_id,id):a",
            "trader_id,settlement_currency->currency(trader_id,id):a",
            "trader_id->trader(id):c",
        ],
    ),
    (
        "order",
        Some("text:NO"),
        "trader_id,id",
        &[
            "trader_id,instrument_id->instrument(trader_id,id):c",
            "trader_id->trader(id):c",
        ],
    ),
    (
        "order_event",
        Some("text:NO"),
        "trader_id,id",
        &[
            "trader_id,client_id->client(trader_id,id):c",
            "trader_id,currency->currency(trader_id,id):a",
            "trader_id,instrument_id->instrument(trader_id,id):c",
            "trader_id->trader(id):c",
        ],
    ),
    (
        "order_position_index",
        Some("text:NO"),
        "trader_id,client_order_id",
        &["trader_id->trader(id):c"],
    ),
    (
        "position_event",
        Some("text:NO"),
        "trader_id,event_sequence",
        &[
            "trader_id,currency->currency(trader_id,id):a",
            "trader_id,instrument_id->instrument(trader_id,id):c",
            "trader_id->trader(id):c",
        ],
    ),
    (
        "position",
        Some("text:NO"),
        "trader_id,id",
        &[
            "trader_id,instrument_id->instrument(trader_id,id):c",
            "trader_id->trader(id):c",
        ],
    ),
    (
        "account_event",
        Some("text:NO"),
        "trader_id,id",
        &[
            "trader_id,account_id->account(trader_id,id):c",
            "trader_id,base_currency->currency(trader_id,id):a",
            "trader_id->trader(id):c",
        ],
    ),
    (
        "trade",
        Some("text:NO"),
        "trader_id,id",
        &[
            "trader_id,instrument_id->instrument(trader_id,id):c",
            "trader_id->trader(id):c",
        ],
    ),
    (
        "quote",
        Some("text:NO"),
        "trader_id,id",
        &[
            "trader_id,instrument_id->instrument(trader_id,id):c",
            "trader_id->trader(id):c",
        ],
    ),
    (
        "bar",
        Some("text:NO"),
        "trader_id,id",
        &[
            "trader_id,instrument_id->instrument(trader_id,id):c",
            "trader_id->trader(id):c",
        ],
    ),
    (
        "signal",
        Some("text:NO"),
        "trader_id,id",
        &["trader_id->trader(id):c"],
    ),
    (
        "custom",
        Some("text:NO"),
        "trader_id,id",
        &["trader_id->trader(id):c"],
    ),
];

const LEGACY_CACHE_COLUMNS: &[(&str, &str)] = &[
    ("general", "id:text:NO,trader_id:text:NO,value:bytea:NO"),
    ("trader", "id:text:NO,instance_id:uuid:YES"),
    ("account", "id:text:NO"),
    ("client", "id:text:NO"),
    (
        "strategy",
        "id:text:NO,manage_contingent_orders:bool:YES,manage_gtd_expiry:bool:YES,oms_type:text:YES,order_id_tag:text:YES",
    ),
    (
        "currency",
        "currency_type:currency_type:YES,id:text:NO,iso4217:int4:YES,name:text:YES,precision:int4:YES",
    ),
    (
        "instrument",
        "activation_ns:text:YES,asset_class:asset_class:YES,base_currency:text:YES,created_at:timestamptz:YES,exchange:text:YES,expiration_ns:text:YES,id:text:NO,is_inverse:bool:YES,isin:text:YES,kind:text:YES,lot_size:text:YES,maker_fee:text:YES,margin_init:text:NO,margin_maint:text:NO,max_notional:text:YES,max_price:text:YES,max_quantity:text:YES,min_notional:text:YES,min_price:text:YES,min_quantity:text:YES,multiplier:text:YES,option_kind:text:YES,price_increment:text:NO,price_precision:int4:NO,quote_currency:text:YES,raw_symbol:text:NO,settlement_currency:text:YES,size_increment:text:YES,size_precision:int4:YES,strategy_type:text:YES,strike_price:text:YES,taker_fee:text:YES,ts_event:text:NO,ts_init:text:NO,underlying:text:YES,updated_at:timestamptz:YES",
    ),
    (
        "order",
        "account_id:text:YES,activation_price:text:YES,avg_px:numeric:YES,client_order_id:text:NO,commissions:_text:YES,contingency_type:text:YES,created_at:timestamptz:YES,display_qty:text:YES,emulation_trigger:text:YES,exec_algorithm_id:text:YES,exec_algorithm_params:jsonb:YES,exec_spawn_id:text:YES,expire_time:text:YES,filled_qty:text:YES,id:text:NO,init_id:text:NO,instrument_id:text:YES,is_post_only:bool:YES,is_quote_quantity:bool:YES,is_reduce_only:bool:YES,last_trade_id:text:YES,limit_offset:text:YES,linked_order_ids:_text:YES,liquidity_side:text:YES,order_list_id:text:YES,order_side:text:NO,order_type:text:NO,parent_order_id:text:YES,position_id:text:YES,price:text:YES,quantity:text:NO,slippage:numeric:YES,status:text:NO,strategy_id:text:NO,tags:_text:YES,time_in_force:text:NO,trader_id:text:YES,trailing_offset:text:YES,trailing_offset_type:text:YES,trigger_instrument_id:text:YES,trigger_price:text:YES,trigger_type:text:YES,ts_init:text:NO,ts_last:text:NO,updated_at:timestamptz:YES,venue_order_id:text:YES",
    ),
    (
        "order_event",
        "account_id:text:YES,activation_price:text:YES,client_id:text:YES,client_order_id:text:NO,commission:text:YES,contingency_type:text:YES,created_at:timestamptz:YES,currency:text:YES,display_qty:text:YES,emulation_trigger:text:YES,exec_algorithm_id:text:YES,exec_algorithm_params:jsonb:YES,exec_spawn_id:text:YES,expire_time:text:YES,id:text:NO,instrument_id:text:YES,kind:text:NO,last_px:text:YES,last_qty:text:YES,limit_offset:text:YES,linked_order_ids:_text:YES,liquidity_side:text:YES,order_list_id:text:YES,order_side:text:YES,order_type:text:YES,parent_order_id:text:YES,position_id:text:YES,post_only:bool:YES,price:text:YES,quantity:text:YES,quote_quantity:bool:YES,reason:text:YES,reconciliation:bool:YES,reduce_only:bool:YES,strategy_id:text:NO,tags:_text:YES,time_in_force:text:YES,trade_id:text:YES,trader_id:text:YES,trailing_offset:text:YES,trailing_offset_type:trailing_offset_type:YES,trigger_instrument_id:text:YES,trigger_price:text:YES,trigger_type:text:YES,ts_event:text:NO,ts_init:text:NO,updated_at:timestamptz:YES,venue_order_id:text:YES",
    ),
    (
        "order_position_index",
        "client_order_id:text:NO,created_at:timestamptz:YES,position_id:text:NO,updated_at:timestamptz:YES",
    ),
    (
        "position_event",
        "account_id:text:NO,client_order_id:text:NO,commission:text:YES,created_at:timestamptz:YES,currency:text:YES,event_sequence:int8:NO,id:text:NO,instrument_id:text:YES,kind:text:NO,last_px:text:NO,last_qty:text:NO,liquidity_side:text:NO,order_side:text:NO,order_type:text:NO,position_id:text:NO,strategy_id:text:NO,trade_id:text:NO,trader_id:text:YES,ts_event:text:NO,ts_init:text:NO,updated_at:timestamptz:YES,venue_order_id:text:NO",
    ),
    (
        "position",
        "account_id:text:NO,avg_px_close:float8:YES,avg_px_open:float8:NO,base_currency:text:YES,closing_order_id:text:YES,commissions:_text:YES,created_at:timestamptz:YES,duration_ns:text:YES,entry:text:NO,id:text:NO,instrument_id:text:YES,opening_order_id:text:NO,peak_qty:text:NO,quantity:text:NO,quote_currency:text:NO,realized_pnl:text:YES,realized_return:float8:YES,replay_state:jsonb:YES,settlement_currency:text:NO,side:text:NO,signed_qty:float8:NO,strategy_id:text:NO,trader_id:text:YES,ts_closed:text:YES,ts_init:text:NO,ts_last:text:NO,ts_opened:text:NO,unrealized_pnl:text:YES,updated_at:timestamptz:YES",
    ),
    (
        "account_event",
        "account_id:text:YES,balances:jsonb:YES,base_currency:text:YES,created_at:timestamptz:YES,id:text:NO,is_reported:bool:YES,kind:text:NO,margins:jsonb:YES,ts_event:text:NO,ts_init:text:NO,updated_at:timestamptz:YES",
    ),
    (
        "trade",
        "aggressor_side:aggressor_side:YES,created_at:timestamptz:YES,id:int8:NO,instrument_id:text:YES,price:text:NO,quantity:text:NO,ts_event:text:NO,ts_init:text:NO,updated_at:timestamptz:YES,venue_trade_id:text:YES",
    ),
    (
        "quote",
        "ask_price:text:NO,ask_size:text:NO,bid_price:text:NO,bid_size:text:NO,created_at:timestamptz:YES,id:int8:NO,instrument_id:text:YES,ts_event:text:NO,ts_init:text:NO,updated_at:timestamptz:YES",
    ),
    (
        "bar",
        "aggregation_source:aggregation_source:NO,bar_aggregation:bar_aggregation:NO,close:text:NO,created_at:timestamptz:YES,high:text:NO,id:int8:NO,instrument_id:text:YES,low:text:NO,open:text:NO,price_type:price_type:NO,step:int4:NO,ts_event:text:NO,ts_init:text:NO,updated_at:timestamptz:YES,volume:text:NO",
    ),
    (
        "signal",
        "created_at:timestamptz:YES,id:int8:NO,name:text:NO,ts_event:text:NO,ts_init:text:NO,updated_at:timestamptz:YES,value:text:NO",
    ),
    (
        "custom",
        "created_at:timestamptz:YES,data_type:text:NO,id:int8:NO,identifier:text:NO,metadata:jsonb:NO,ts_event:text:NO,ts_init:text:NO,updated_at:timestamptz:YES,value:jsonb:NO",
    ),
];
const OWNED_CACHE_COLUMNS: &[(&str, &str)] = &[
    ("general", "id:text:NO,trader_id:text:NO,value:bytea:NO"),
    ("trader", "id:text:NO,instance_id:uuid:YES"),
    ("account", "id:text:NO,trader_id:text:NO"),
    ("client", "id:text:NO,trader_id:text:NO"),
    (
        "strategy",
        "id:text:NO,manage_contingent_orders:bool:YES,manage_gtd_expiry:bool:YES,oms_type:text:YES,order_id_tag:text:YES,trader_id:text:NO",
    ),
    (
        "currency",
        "currency_type:currency_type:YES,id:text:NO,iso4217:int4:YES,name:text:YES,precision:int4:YES,trader_id:text:NO",
    ),
    (
        "instrument",
        "activation_ns:text:YES,asset_class:asset_class:YES,base_currency:text:YES,created_at:timestamptz:YES,exchange:text:YES,expiration_ns:text:YES,id:text:NO,is_inverse:bool:YES,isin:text:YES,kind:text:YES,lot_size:text:YES,maker_fee:text:YES,margin_init:text:NO,margin_maint:text:NO,max_notional:text:YES,max_price:text:YES,max_quantity:text:YES,min_notional:text:YES,min_price:text:YES,min_quantity:text:YES,multiplier:text:YES,option_kind:text:YES,price_increment:text:NO,price_precision:int4:NO,quote_currency:text:YES,raw_symbol:text:NO,settlement_currency:text:YES,size_increment:text:YES,size_precision:int4:YES,strategy_type:text:YES,strike_price:text:YES,taker_fee:text:YES,trader_id:text:NO,ts_event:text:NO,ts_init:text:NO,underlying:text:YES,updated_at:timestamptz:YES",
    ),
    (
        "order",
        "account_id:text:YES,activation_price:text:YES,avg_px:numeric:YES,client_order_id:text:NO,commissions:_text:YES,contingency_type:text:YES,created_at:timestamptz:YES,display_qty:text:YES,emulation_trigger:text:YES,exec_algorithm_id:text:YES,exec_algorithm_params:jsonb:YES,exec_spawn_id:text:YES,expire_time:text:YES,filled_qty:text:YES,id:text:NO,init_id:text:NO,instrument_id:text:YES,is_post_only:bool:YES,is_quote_quantity:bool:YES,is_reduce_only:bool:YES,last_trade_id:text:YES,limit_offset:text:YES,linked_order_ids:_text:YES,liquidity_side:text:YES,order_list_id:text:YES,order_side:text:NO,order_type:text:NO,parent_order_id:text:YES,position_id:text:YES,price:text:YES,quantity:text:NO,slippage:numeric:YES,status:text:NO,strategy_id:text:NO,tags:_text:YES,time_in_force:text:NO,trader_id:text:NO,trailing_offset:text:YES,trailing_offset_type:text:YES,trigger_instrument_id:text:YES,trigger_price:text:YES,trigger_type:text:YES,ts_init:text:NO,ts_last:text:NO,updated_at:timestamptz:YES,venue_order_id:text:YES",
    ),
    (
        "order_event",
        "account_id:text:YES,activation_price:text:YES,client_id:text:YES,client_order_id:text:NO,commission:text:YES,contingency_type:text:YES,created_at:timestamptz:YES,currency:text:YES,display_qty:text:YES,emulation_trigger:text:YES,exec_algorithm_id:text:YES,exec_algorithm_params:jsonb:YES,exec_spawn_id:text:YES,expire_time:text:YES,id:text:NO,instrument_id:text:YES,kind:text:NO,last_px:text:YES,last_qty:text:YES,limit_offset:text:YES,linked_order_ids:_text:YES,liquidity_side:text:YES,order_list_id:text:YES,order_side:text:YES,order_type:text:YES,parent_order_id:text:YES,position_id:text:YES,post_only:bool:YES,price:text:YES,quantity:text:YES,quote_quantity:bool:YES,reason:text:YES,reconciliation:bool:YES,reduce_only:bool:YES,strategy_id:text:NO,tags:_text:YES,time_in_force:text:YES,trade_id:text:YES,trader_id:text:NO,trailing_offset:text:YES,trailing_offset_type:trailing_offset_type:YES,trigger_instrument_id:text:YES,trigger_price:text:YES,trigger_type:text:YES,ts_event:text:NO,ts_init:text:NO,updated_at:timestamptz:YES,venue_order_id:text:YES",
    ),
    (
        "order_position_index",
        "client_order_id:text:NO,created_at:timestamptz:YES,position_id:text:NO,trader_id:text:NO,updated_at:timestamptz:YES",
    ),
    (
        "position_event",
        "account_id:text:NO,client_order_id:text:NO,commission:text:YES,created_at:timestamptz:YES,currency:text:YES,event_sequence:int8:NO,id:text:NO,instrument_id:text:YES,kind:text:NO,last_px:text:NO,last_qty:text:NO,liquidity_side:text:NO,order_side:text:NO,order_type:text:NO,position_id:text:NO,strategy_id:text:NO,trade_id:text:NO,trader_id:text:NO,ts_event:text:NO,ts_init:text:NO,updated_at:timestamptz:YES,venue_order_id:text:NO",
    ),
    (
        "position",
        "account_id:text:NO,avg_px_close:float8:YES,avg_px_open:float8:NO,base_currency:text:YES,closing_order_id:text:YES,commissions:_text:YES,created_at:timestamptz:YES,duration_ns:text:YES,entry:text:NO,id:text:NO,instrument_id:text:YES,opening_order_id:text:NO,peak_qty:text:NO,quantity:text:NO,quote_currency:text:NO,realized_pnl:text:YES,realized_return:float8:YES,replay_state:jsonb:YES,settlement_currency:text:NO,side:text:NO,signed_qty:float8:NO,strategy_id:text:NO,trader_id:text:NO,ts_closed:text:YES,ts_init:text:NO,ts_last:text:NO,ts_opened:text:NO,unrealized_pnl:text:YES,updated_at:timestamptz:YES",
    ),
    (
        "account_event",
        "account_id:text:YES,balances:jsonb:YES,base_currency:text:YES,created_at:timestamptz:YES,id:text:NO,is_reported:bool:YES,kind:text:NO,margins:jsonb:YES,trader_id:text:NO,ts_event:text:NO,ts_init:text:NO,updated_at:timestamptz:YES",
    ),
    (
        "trade",
        "aggressor_side:aggressor_side:YES,created_at:timestamptz:YES,id:int8:NO,instrument_id:text:YES,price:text:NO,quantity:text:NO,trader_id:text:NO,ts_event:text:NO,ts_init:text:NO,updated_at:timestamptz:YES,venue_trade_id:text:YES",
    ),
    (
        "quote",
        "ask_price:text:NO,ask_size:text:NO,bid_price:text:NO,bid_size:text:NO,created_at:timestamptz:YES,id:int8:NO,instrument_id:text:YES,trader_id:text:NO,ts_event:text:NO,ts_init:text:NO,updated_at:timestamptz:YES",
    ),
    (
        "bar",
        "aggregation_source:aggregation_source:NO,bar_aggregation:bar_aggregation:NO,close:text:NO,created_at:timestamptz:YES,high:text:NO,id:int8:NO,instrument_id:text:YES,low:text:NO,open:text:NO,price_type:price_type:NO,step:int4:NO,trader_id:text:NO,ts_event:text:NO,ts_init:text:NO,updated_at:timestamptz:YES,volume:text:NO",
    ),
    (
        "signal",
        "created_at:timestamptz:YES,id:int8:NO,name:text:NO,trader_id:text:NO,ts_event:text:NO,ts_init:text:NO,updated_at:timestamptz:YES,value:text:NO",
    ),
    (
        "custom",
        "created_at:timestamptz:YES,data_type:text:NO,id:int8:NO,identifier:text:NO,metadata:jsonb:NO,trader_id:text:NO,ts_event:text:NO,ts_init:text:NO,updated_at:timestamptz:YES,value:jsonb:NO",
    ),
];

const CACHE_SHAPE_SQL: &str = "SELECT t.relname::text,
    (SELECT data_type || ':' || is_nullable FROM information_schema.columns
     WHERE table_schema='public' AND table_name=t.relname AND column_name='trader_id'),
    COALESCE((SELECT string_agg(a.attname,',' ORDER BY array_position(c.conkey,a.attnum))
     FROM pg_constraint c JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=ANY(c.conkey)
     WHERE c.conrelid=t.oid AND c.contype='p'),''),
    ARRAY(SELECT concat(
        array_to_string(ARRAY(SELECT a.attname::text FROM pg_attribute a
            WHERE a.attrelid=c.conrelid AND a.attnum=ANY(c.conkey)
            ORDER BY array_position(c.conkey,a.attnum)),','),'->',target.relname,'(',
        array_to_string(ARRAY(SELECT a.attname::text FROM pg_attribute a
            WHERE a.attrelid=c.confrelid AND a.attnum=ANY(c.confkey)
            ORDER BY array_position(c.confkey,a.attnum)),','),'):',c.confdeltype)
        FROM pg_constraint c JOIN pg_class target ON target.oid=c.confrelid
        WHERE c.conrelid=t.oid AND c.contype='f' ORDER BY 1),
    (SELECT string_agg(column_name || ':' || udt_name || ':' || is_nullable,',' ORDER BY column_name COLLATE \"C\")
     FROM information_schema.columns WHERE table_schema='public' AND table_name=t.relname)
    FROM pg_class t JOIN pg_namespace n ON n.oid=t.relnamespace
    WHERE n.nspname='public' AND t.relkind='r'";
const CACHE_REPLAY_INDEX_SQL: &str =
    "SELECT string_agg(a.attname,',' ORDER BY array_position(i.indkey::smallint[],a.attnum))
    FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
    JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=ANY(i.indkey)
    WHERE c.oid=to_regclass('public.idx_position_event_position_id')";

fn validate_cache_schema(
    tables: &[CacheTableShape],
    replay_index: Option<&str>,
    owned: bool,
) -> anyhow::Result<()> {
    let expected = if owned {
        OWNED_CACHE_TABLES
    } else {
        LEGACY_CACHE_TABLES
    };
    for (name, owner, key, foreign_keys) in expected {
        let table = tables
            .iter()
            .find(|table| table.0 == *name)
            .ok_or_else(|| anyhow::anyhow!("cache table {name} is missing"))?;
        let columns = if owned {
            OWNED_CACHE_COLUMNS
        } else {
            LEGACY_CACHE_COLUMNS
        };
        anyhow::ensure!(
            columns
                .iter()
                .any(|(table_name, shape)| *table_name == *name && table.4 == *shape),
            "cache table {name} has incompatible columns"
        );
        let mut found_foreign_keys = table.3.iter().map(String::as_str).collect::<Vec<_>>();
        found_foreign_keys.sort_unstable();
        if table.1.as_deref() != *owner || table.2 != *key || found_foreign_keys != *foreign_keys {
            anyhow::bail!(
                "cache table {name} has an incompatible {} ownership schema",
                if owned { "st.47" } else { "st.46" }
            );
        }
    }
    let expected_index = if owned {
        "trader_id,position_id,event_sequence"
    } else {
        "position_id,event_sequence"
    };
    anyhow::ensure!(
        replay_index == Some(expected_index),
        "position replay index has an incompatible ownership schema"
    );
    Ok(())
}

pub(crate) async fn check_cache_ownership_schema(pool: &PgPool) -> anyhow::Result<()> {
    let tables = sqlx::query_as::<_, CacheTableShape>(CACHE_SHAPE_SQL)
        .fetch_all(pool)
        .await?;
    let replay_index: Option<String> = sqlx::query_scalar(CACHE_REPLAY_INDEX_SQL)
        .fetch_one(pool)
        .await?;
    validate_cache_schema(&tables, replay_index.as_deref(), true)
}

#[derive(Debug, Clone)]
struct LegacyCacheRow {
    table: String,
    key: String,
    owner: Option<TraderId>,
    dependencies: Vec<(String, String)>,
    history: Option<(String, String)>,
}

type CacheOwnerMap = BTreeMap<(String, String), BTreeSet<String>>;

fn cache_owner_assignments(manifest: &[CacheOwnerAssignment]) -> anyhow::Result<CacheOwnerMap> {
    let mut assignments = BTreeMap::new();
    for entry in manifest {
        anyhow::ensure!(
            LEGACY_CACHE_TABLES.iter().any(|row| row.0 == entry.table)
                && entry.table != "general"
                && entry.table != "trader",
            "unknown or already-owned cache table {:?}",
            entry.table
        );
        anyhow::ensure!(
            !entry.traders.is_empty(),
            "empty owners for {} {:?}",
            entry.table,
            entry.key
        );
        let mut owners = BTreeSet::new();
        for owner in &entry.traders {
            TraderId::new_checked(owner)?;
            anyhow::ensure!(
                owners.insert(owner.clone()),
                "duplicate owner {owner} for {} {:?}",
                entry.table,
                entry.key
            );
        }
        anyhow::ensure!(
            assignments
                .insert((entry.table.clone(), entry.key.clone()), owners)
                .is_none(),
            "duplicate cache ownership entry for {} {:?}",
            entry.table,
            entry.key
        );
    }
    Ok(assignments)
}

fn plan_cache_owners(
    rows: &[LegacyCacheRow],
    manifest: &[CacheOwnerAssignment],
) -> anyhow::Result<String> {
    let mut assignments = cache_owner_assignments(manifest)?;
    let mut effective = BTreeMap::new();
    let mut histories: BTreeMap<(String, String), BTreeSet<String>> = BTreeMap::new();
    for row in rows {
        let address = (row.table.clone(), row.key.clone());
        let owners = if let Some(owner) = row.owner {
            anyhow::ensure!(
                !assignments.contains_key(&address),
                "owner override for {} {:?}",
                row.table,
                row.key
            );
            if let Some(history) = &row.history {
                histories
                    .entry(history.clone())
                    .or_default()
                    .insert(owner.to_string());
            }
            BTreeSet::from([owner.to_string()])
        } else {
            assignments
                .remove(&address)
                .ok_or_else(|| anyhow::anyhow!("missing owners for {} {:?}", row.table, row.key))?
        };
        anyhow::ensure!(
            effective.insert(address, owners).is_none(),
            "duplicate legacy primary key for {} {:?}",
            row.table,
            row.key
        );
    }
    anyhow::ensure!(
        assignments.is_empty(),
        "extra cache ownership entries: {:?}",
        assignments.keys().collect::<Vec<_>>()
    );
    let mut result = Vec::new();
    for row in rows {
        let owners = &effective[&(row.table.clone(), row.key.clone())];
        if row.owner.is_none()
            && let Some(history) = &row.history
            && let Some(existing) = histories.get(history)
        {
            anyhow::ensure!(
                owners.is_subset(existing),
                "conflicting owners for {} history {:?}",
                history.0,
                history.1
            );
        }
        for owner in owners {
            for dependency in &row.dependencies {
                anyhow::ensure!(
                    effective
                        .get(dependency)
                        .is_some_and(|owners| owners.contains(owner)),
                    "{} {:?} owned by {owner} requires {} {:?} with that owner",
                    row.table,
                    row.key,
                    dependency.0,
                    dependency.1
                );
            }
            result
                .push(serde_json::json!({"table_name":row.table,"key":row.key,"trader_id":owner}));
        }
    }
    Ok(serde_json::to_string(&result)?)
}

#[async_trait::async_trait]
trait CacheMigrationConnection {
    async fn check_legacy_cache(&mut self) -> anyhow::Result<()>;
    async fn cache_rows(&mut self) -> anyhow::Result<Vec<LegacyCacheRow>>;
    async fn execute_cache_migration(
        &mut self,
        statement: &str,
        manifest: Option<&str>,
    ) -> anyhow::Result<()>;
}

#[async_trait::async_trait]
impl CacheMigrationConnection for PgConnection {
    async fn check_legacy_cache(&mut self) -> anyhow::Result<()> {
        let tables = sqlx::query_as::<_, CacheTableShape>(CACHE_SHAPE_SQL)
            .fetch_all(&mut *self)
            .await?;
        let replay_index: Option<String> = sqlx::query_scalar(CACHE_REPLAY_INDEX_SQL)
            .fetch_one(self)
            .await?;
        validate_cache_schema(&tables, replay_index.as_deref(), false)
    }

    async fn cache_rows(&mut self) -> anyhow::Result<Vec<LegacyCacheRow>> {
        let mut rows = Vec::new();
        for (table, owner, key, _) in LEGACY_CACHE_TABLES {
            if *table == "general" || *table == "trader" {
                continue;
            }
            let owner_column = if owner.is_some() {
                "trader_id"
            } else {
                "NULL::text"
            };
            let dependencies: &[(&str, &str)] = match *table {
                "instrument" => &[
                    ("base_currency", "currency"),
                    ("quote_currency", "currency"),
                    ("settlement_currency", "currency"),
                ],
                "order" | "position" | "trade" | "quote" | "bar" => {
                    &[("instrument_id", "instrument")]
                }
                "order_event" => &[
                    ("instrument_id", "instrument"),
                    ("client_id", "client"),
                    ("currency", "currency"),
                ],
                "position_event" => &[("instrument_id", "instrument"), ("currency", "currency")],
                "account_event" => &[("account_id", "account"), ("base_currency", "currency")],
                _ => &[],
            };
            let columns = dependencies
                .iter()
                .map(|(column, _)| format!("{column}::text"))
                .collect::<Vec<_>>()
                .join(",");
            let columns = if columns.is_empty() {
                "ARRAY[]::text[]".to_string()
            } else {
                format!("ARRAY[{columns}]")
            };
            let history_column = match *table {
                "order" | "order_event" => "client_order_id",
                "position" => "id",
                "position_event" => "position_id",
                _ => "NULL::text",
            };
            let statement = format!(
                "SELECT \"{key}\"::text,{owner_column},{columns},{history_column} FROM public.\"{table}\""
            );
            let inventory: Vec<(String, Option<String>, Vec<Option<String>>, Option<String>)> =
                sqlx::query_as(AssertSqlSafe(statement))
                    .fetch_all(&mut *self)
                    .await?;
            for (key, owner, values, history) in inventory {
                let dependencies = dependencies
                    .iter()
                    .zip(values)
                    .filter_map(|((_, target), key)| key.map(|key| ((*target).to_string(), key)))
                    .collect();
                let history = history.map(|key| {
                    (
                        if table.starts_with("order") {
                            "order"
                        } else {
                            "position"
                        }
                        .to_string(),
                        key,
                    )
                });
                rows.push(LegacyCacheRow {
                    table: (*table).to_string(),
                    key,
                    owner: owner.map(TraderId::new_checked).transpose()?,
                    dependencies,
                    history,
                });
            }
        }
        Ok(rows)
    }

    async fn execute_cache_migration(
        &mut self,
        statement: &str,
        manifest: Option<&str>,
    ) -> anyhow::Result<()> {
        let mut query = sqlx::query(AssertSqlSafe(statement));
        if let Some(manifest) = manifest {
            query = query.bind(manifest);
        }
        query.execute(self).await?;
        Ok(())
    }
}

/// Assigns explicit owners to the st.46 cache schema in one transaction.
///
/// # Errors
///
/// Rejects incompatible schemas, incomplete assignments and missing owned dependencies.
pub async fn migrate_cache_owners(
    connection: &mut PgConnection,
    owners: &[CacheOwnerAssignment],
) -> anyhow::Result<()> {
    migrate_cache_owners_on(connection, owners).await
}

async fn migrate_cache_owners_on(
    connection: &mut impl CacheMigrationConnection,
    owners: &[CacheOwnerAssignment],
) -> anyhow::Result<()> {
    connection.check_legacy_cache().await?;
    connection.execute_cache_migration("BEGIN;", None).await?;
    let result = async {
        let statements = split_sql_statements(include_str!(
            "../../../../schema/sql/migrations/20261218_cache_owners.sql"
        ));
        connection
            .execute_cache_migration(&statements[0], None)
            .await?;
        connection.check_legacy_cache().await?;
        let rows = connection.cache_rows().await?;
        let manifest = plan_cache_owners(&rows, owners)?;
        for statement in statements.iter().skip(1) {
            let parameter = statement
                .starts_with("INSERT INTO cache_owner_map")
                .then_some(manifest.as_str());
            connection
                .execute_cache_migration(statement, parameter)
                .await?;
        }
        connection.execute_cache_migration("COMMIT;", None).await
    }
    .await;
    if let Err(original) = result {
        if let Err(error) = connection.execute_cache_migration("ROLLBACK;", None).await {
            anyhow::bail!("{original:#}; rollback failed: {error}");
        }
        return Err(original);
    }
    Ok(())
}

/// Drops the Postgres database with the given name using the provided connection pool.
///
/// # Errors
///
/// Returns an error if the DROP DATABASE command fails.
pub async fn drop_postgres(pg: &PgPool, database: String) -> anyhow::Result<()> {
    validate_sql_identifier(&database, "database")?;

    sqlx::query(AssertSqlSafe(format!(
        "ALTER DATABASE {database} OWNER TO SESSION_USER"
    )))
    .execute(pg)
    .await?;

    // Execute drop owned
    match sqlx::query(AssertSqlSafe(format!("DROP OWNED BY {database}")))
        .execute(pg)
        .await
    {
        Ok(_) => log::info!("Dropped owned objects by role {database}"),
        Err(e) => {
            let err_msg = e.to_string();
            if err_msg.contains("2BP01") || err_msg.contains("required by the database system") {
                log::warn!("Skipping system-required objects for role {database}");
            } else {
                log::error!("Error dropping owned by role {database}: {e:?}");
            }
        }
    }

    // Revoke connect
    match sqlx::query(AssertSqlSafe(format!(
        "REVOKE CONNECT ON DATABASE {database} FROM {database};"
    )))
    .execute(pg)
    .await
    {
        Ok(_) => log::info!("Revoked connect privileges from role {database}"),
        Err(e) => log::error!("Error revoking connect privileges from role {database}: {e:?}"),
    }

    // Revoke privileges
    match sqlx::query(AssertSqlSafe(format!(
        "REVOKE ALL PRIVILEGES ON DATABASE {database} FROM {database};"
    )))
    .execute(pg)
    .await
    {
        Ok(_) => log::info!("Revoked all privileges from role {database}"),
        Err(e) => log::error!("Error revoking all privileges from role {database}: {e:?}"),
    }

    // Execute drop schema
    match sqlx::query("DROP SCHEMA IF EXISTS public CASCADE")
        .execute(pg)
        .await
    {
        Ok(_) => log::info!("Dropped schema public"),
        Err(e) => log::error!("Error dropping schema public: {e:?}"),
    }

    // Drop role
    match sqlx::query(AssertSqlSafe(format!("DROP ROLE IF EXISTS {database};")))
        .execute(pg)
        .await
    {
        Ok(_) => log::info!("Dropped role {database}"),
        Err(e) => {
            let err_msg = e.to_string();
            if err_msg.contains("55006") || err_msg.contains("current user cannot be dropped") {
                log::warn!("Cannot drop currently connected role {database}");
            } else {
                anyhow::bail!("Error dropping role {database}: {e:?}");
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {

    fn cache_row(table: &str, key: &str, owner: Option<&str>) -> LegacyCacheRow {
        LegacyCacheRow {
            table: table.to_string(),
            key: key.to_string(),
            owner: owner.map(TraderId::from),
            dependencies: Vec::new(),
            history: None,
        }
    }

    fn cache_assignment(table: &str, key: &str, traders: &[&str]) -> CacheOwnerAssignment {
        CacheOwnerAssignment {
            table: table.to_string(),
            key: key.to_string(),
            traders: traders.iter().map(|value| (*value).to_string()).collect(),
        }
    }

    #[test]
    fn cache_owner_planner_preserves_owned_rows_and_copies_shared_rows() {
        let mut event = cache_row("position_event", "101", Some("A-001"));
        event
            .dependencies
            .push(("instrument".to_string(), "same-id".to_string()));
        let mut second = event.clone();
        second.key = "102".to_string();
        let rows = vec![cache_row("instrument", "same-id", None), event, second];
        let manifest = vec![cache_assignment(
            "instrument",
            "same-id",
            &["A-001", "B-001"],
        )];
        let result: Vec<serde_json::Value> =
            serde_json::from_str(&plan_cache_owners(&rows, &manifest).unwrap()).unwrap();
        assert_eq!(result.len(), 4);
        assert!(result.contains(
            &serde_json::json!({"table_name":"position_event","key":"101","trader_id":"A-001"})
        ));
        assert!(result.contains(
            &serde_json::json!({"table_name":"position_event","key":"102","trader_id":"A-001"})
        ));
        assert!(result.contains(
            &serde_json::json!({"table_name":"instrument","key":"same-id","trader_id":"B-001"})
        ));
        assert_eq!(rows[0].owner, None);
        assert_eq!(rows[1].owner, Some(TraderId::from("A-001")));
    }

    #[test]
    fn cache_owner_planner_rejects_missing_extra_invalid_duplicate_and_conflicting_claims() {
        let row = cache_row("currency", "USD", None);
        let good = cache_assignment("currency", "USD", &["A-001"]);
        let invalid = vec![
            vec![],
            vec![cache_assignment("currency", "extra", &["A-001"])],
            vec![cache_assignment("currency", "USD", &[])],
            vec![cache_assignment("currency", "USD", &["invalid"])],
            vec![cache_assignment("currency", "USD", &["A-001", "A-001"])],
            vec![good.clone(), good.clone()],
            vec![cache_assignment("unknown", "USD", &["A-001"])],
            vec![good, cache_assignment("general", "document", &["A-001"])],
        ];
        for manifest in invalid {
            assert!(plan_cache_owners(std::slice::from_ref(&row), &manifest).is_err());
        }
        assert!(
            plan_cache_owners(
                &[cache_row("order", "id", Some("A-001"))],
                &[cache_assignment("order", "id", &["B-001"])]
            )
            .is_err()
        );
        let mut event = cache_row("order_event", "event-1", Some("A-001"));
        event.history = Some(("order".to_string(), "order-id".to_string()));
        let mut unowned = event.clone();
        unowned.owner = None;
        unowned.key = "event-2".to_string();
        assert!(
            plan_cache_owners(
                &[event, unowned],
                &[cache_assignment("order_event", "event-2", &["B-001"])]
            )
            .is_err()
        );
    }

    #[test]
    fn cache_owner_planner_requires_dependency_closure_for_each_copy() {
        let mut event = cache_row("account_event", "event", None);
        event
            .dependencies
            .push(("account".to_string(), "account".to_string()));
        let rows = vec![cache_row("account", "account", None), event];
        let manifest = vec![
            cache_assignment("account", "account", &["A-001"]),
            cache_assignment("account_event", "event", &["A-001", "B-001"]),
        ];
        assert!(
            plan_cache_owners(&rows, &manifest)
                .unwrap_err()
                .to_string()
                .contains("requires account")
        );
        let manifest = vec![
            cache_assignment("account", "account", &["A-001", "B-001"]),
            cache_assignment("account_event", "event", &["A-001", "B-001"]),
        ];
        assert!(plan_cache_owners(&rows, &manifest).is_ok());
    }

    fn cache_schema_tables(expected: &[ExpectedCacheTable], owned: bool) -> Vec<CacheTableShape> {
        expected
            .iter()
            .map(|(table, owner, key, fks)| {
                (
                    (*table).to_string(),
                    owner.map(str::to_string),
                    (*key).to_string(),
                    fks.iter().map(|fk| (*fk).to_string()).collect(),
                    (if owned {
                        OWNED_CACHE_COLUMNS
                    } else {
                        LEGACY_CACHE_COLUMNS
                    })
                    .iter()
                    .find(|column| column.0 == *table)
                    .unwrap()
                    .1
                    .to_string(),
                )
            })
            .collect()
    }

    #[test]
    fn cache_schema_validation_checks_all_owner_columns_keys_fks_and_replay_index() {
        let legacy = cache_schema_tables(LEGACY_CACHE_TABLES, false);
        let owned = cache_schema_tables(OWNED_CACHE_TABLES, true);
        assert!(validate_cache_schema(&legacy, Some("position_id,event_sequence"), false).is_ok());
        assert!(
            validate_cache_schema(&owned, Some("trader_id,position_id,event_sequence"), true)
                .is_ok()
        );
        assert!(
            validate_cache_schema(&owned, Some("trader_id,position_id,event_sequence"), false)
                .is_err()
        );
        assert!(validate_cache_schema(&legacy, Some("position_id,event_sequence"), true).is_err());
        for index in 0..owned.len() {
            let mut wrong = owned.clone();
            wrong.remove(index);
            assert!(
                validate_cache_schema(&wrong, Some("trader_id,position_id,event_sequence"), true)
                    .is_err()
            );
            let mut wrong = owned.clone();
            wrong[index].2 = "incorrect_key".to_string();
            assert!(
                validate_cache_schema(&wrong, Some("trader_id,position_id,event_sequence"), true)
                    .is_err()
            );
            let mut wrong = owned.clone();
            wrong[index].1 = Some("text:YES".to_string());
            assert!(
                validate_cache_schema(&wrong, Some("trader_id,position_id,event_sequence"), true)
                    .is_err()
            );
            let mut wrong = owned.clone();
            wrong[index].3.push("incorrect_fk".to_string());
            assert!(
                validate_cache_schema(&wrong, Some("trader_id,position_id,event_sequence"), true)
                    .is_err()
            );
        }
        assert!(validate_cache_schema(&owned, None, true).is_err());
        assert!(validate_cache_schema(&owned, Some("position_id,event_sequence"), true).is_err());
    }

    #[derive(Default)]
    struct CacheMigrationDouble {
        rows: Vec<LegacyCacheRow>,
        statements: Vec<(String, Option<String>)>,
        checks: Vec<usize>,
        fail_check: Option<usize>,
        fail_prefix: Option<&'static str>,
        rollback_fails: bool,
    }

    #[async_trait::async_trait]
    impl CacheMigrationConnection for CacheMigrationDouble {
        async fn check_legacy_cache(&mut self) -> anyhow::Result<()> {
            self.checks.push(self.statements.len());
            anyhow::ensure!(
                self.fail_check != Some(self.checks.len()),
                "st.46 ownership schema required"
            );
            Ok(())
        }
        async fn cache_rows(&mut self) -> anyhow::Result<Vec<LegacyCacheRow>> {
            Ok(self.rows.clone())
        }
        async fn execute_cache_migration(
            &mut self,
            statement: &str,
            manifest: Option<&str>,
        ) -> anyhow::Result<()> {
            self.statements
                .push((statement.to_string(), manifest.map(str::to_string)));
            anyhow::ensure!(
                !(statement == "ROLLBACK;" && self.rollback_fails),
                "rollback refused"
            );
            if self
                .fail_prefix
                .is_some_and(|prefix| statement.starts_with(prefix))
            {
                return Err(anyhow::anyhow!("migration detail").context("query refused"));
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn cache_owner_migration_locks_revalidates_plans_then_commits() {
        let mut connection = CacheMigrationDouble {
            rows: vec![cache_row("currency", "USD", None)],
            ..Default::default()
        };
        migrate_cache_owners_on(
            &mut connection,
            &[cache_assignment("currency", "USD", &["A-001", "B-001"])],
        )
        .await
        .unwrap();
        assert_eq!(connection.checks, vec![0, 2]);
        assert_eq!(connection.statements[0].0, "BEGIN;");
        assert_eq!(
            connection.statements[1].0,
            "LOCK TABLE public.\"account\", public.\"account_event\", public.\"bar\", public.\"client\", public.\"currency\", public.\"custom\", public.\"general\", public.\"instrument\", public.\"order\", public.\"order_event\", public.\"order_position_index\", public.\"position\", public.\"position_event\", public.\"quote\", public.\"signal\", public.\"strategy\", public.\"trade\", public.\"trader\" IN ACCESS EXCLUSIVE MODE;"
        );
        let bound = connection
            .statements
            .iter()
            .filter_map(|(_, manifest)| manifest.as_ref())
            .collect::<Vec<_>>();
        assert_eq!(bound.len(), 1);
        let manifest: Vec<serde_json::Value> = serde_json::from_str(bound[0]).unwrap();
        assert_eq!(manifest.len(), 2);
        assert_eq!(connection.statements.last().unwrap().0, "COMMIT;");
        assert_eq!(connection.rows[0].key, "USD");
    }

    #[tokio::test]
    async fn cache_owner_migration_preserves_errors_and_rolls_back_every_failure() {
        for prefix in [
            "BEGIN;",
            "LOCK TABLE",
            "CREATE TEMP TABLE cache_old_",
            "ALTER TABLE",
            "COMMIT;",
        ] {
            let mut connection = CacheMigrationDouble {
                fail_prefix: Some(prefix),
                ..Default::default()
            };
            let error = migrate_cache_owners_on(&mut connection, &[])
                .await
                .unwrap_err();
            assert_eq!(format!("{error:#}"), "query refused: migration detail");
            assert_eq!(
                connection.statements.last().unwrap().0,
                if prefix == "BEGIN;" {
                    "BEGIN;"
                } else {
                    "ROLLBACK;"
                }
            );
        }
        for check in [1, 2] {
            let mut connection = CacheMigrationDouble {
                fail_check: Some(check),
                ..Default::default()
            };
            assert!(migrate_cache_owners_on(&mut connection, &[]).await.is_err());
            if check == 1 {
                assert!(connection.statements.is_empty());
            } else {
                assert_eq!(connection.statements.last().unwrap().0, "ROLLBACK;");
            }
        }
        let mut connection = CacheMigrationDouble {
            rows: vec![cache_row("currency", "USD", None)],
            ..Default::default()
        };
        assert!(
            migrate_cache_owners_on(&mut connection, &[])
                .await
                .unwrap_err()
                .to_string()
                .contains("missing owners")
        );
        assert_eq!(connection.statements.len(), 3);
        assert_eq!(connection.statements.last().unwrap().0, "ROLLBACK;");
        let mut connection = CacheMigrationDouble {
            fail_prefix: Some("ALTER TABLE"),
            rollback_fails: true,
            ..Default::default()
        };
        let error = migrate_cache_owners_on(&mut connection, &[])
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "query refused: migration detail; rollback failed: rollback refused"
        );
    }

    use rstest::rstest;

    use super::*;

    #[rstest]
    fn general_migration_requires_exact_legacy_shape_and_identifies_migrated_tables() {
        let mut columns = vec![
            ("id".to_string(), "text".to_string(), "NO".to_string()),
            ("value".to_string(), "bytea".to_string(), "NO".to_string()),
        ];
        assert!(validate_legacy_general_shape(&columns, &["id".to_string()]).is_ok());
        assert!(
            validate_legacy_general_shape(&[], &[])
                .unwrap_err()
                .to_string()
                .contains("database init")
        );
        assert!(validate_legacy_general_shape(&columns, &[]).is_err());
        columns.push((
            "trader_id".to_string(),
            "text".to_string(),
            "NO".to_string(),
        ));
        assert_eq!(
            validate_legacy_general_shape(&columns, &["trader_id".to_string(), "id".to_string()])
                .unwrap_err()
                .to_string(),
            "general table is already migrated",
        );
        assert_eq!(
            validate_legacy_general_shape(&columns, &["id".to_string()])
                .unwrap_err()
                .to_string(),
            "general table has a partial ownership schema",
        );
    }

    #[derive(Default)]
    struct MigrationConnectionDouble {
        statements: Vec<(String, Option<String>)>,
        checks: Vec<usize>,
        fail_prefix: Option<&'static str>,
        fail_check: Option<usize>,
        rollback_fails: bool,
    }

    #[async_trait::async_trait]
    impl GeneralMigrationConnection for MigrationConnectionDouble {
        async fn check_legacy(&mut self) -> anyhow::Result<()> {
            self.checks.push(self.statements.len());
            if self.fail_check == Some(self.checks.len()) {
                anyhow::bail!("legacy schema required");
            }
            Ok(())
        }

        async fn execute_migration(
            &mut self,
            statement: &str,
            manifest: Option<&str>,
        ) -> anyhow::Result<()> {
            self.statements
                .push((statement.to_string(), manifest.map(str::to_string)));

            if statement == "ROLLBACK;" && self.rollback_fails {
                anyhow::bail!("rollback refused");
            }

            if self
                .fail_prefix
                .is_some_and(|prefix| statement.starts_with(prefix))
            {
                let e = anyhow::anyhow!("migration detail").context("query refused");
                return Err(e);
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn general_owner_migration_binds_manifest_and_locks_before_rechecking() {
        let mut connection = MigrationConnectionDouble::default();
        let owners = vec![(
            "value'; DROP TABLE general; --".to_string(),
            TraderId::from("TESTER-000"),
        )];
        migrate_general_owners_on(&mut connection, &owners)
            .await
            .unwrap();
        assert_eq!(connection.checks, vec![0, 2]);
        assert_eq!(connection.statements[0], ("BEGIN;".to_string(), None));
        assert_eq!(
            connection.statements[1],
            (
                "LOCK TABLE public.general IN ACCESS EXCLUSIVE MODE;".to_string(),
                None
            )
        );
        assert_eq!(
            connection.statements.last().unwrap(),
            &("COMMIT;".to_string(), None)
        );
        let bound = connection
            .statements
            .iter()
            .filter_map(|(_, value)| value.as_ref())
            .collect::<Vec<_>>();
        assert_eq!(bound.len(), 1);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(bound[0]).unwrap(),
            serde_json::json!([{"key": owners[0].0, "trader_id": "TESTER-000"}])
        );
        assert!(
            connection
                .statements
                .iter()
                .all(|(sql, _)| !sql.contains(&owners[0].0))
        );
        assert_eq!(
            connection
                .statements
                .iter()
                .filter(|(sql, _)| sql.starts_with("DO $$"))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn general_owner_migration_rolls_back_query_failure() {
        let mut connection = MigrationConnectionDouble {
            fail_prefix: Some("ALTER TABLE"),
            ..Default::default()
        };
        let error = migrate_general_owners_on(&mut connection, &[])
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "query refused");
        assert_eq!(
            connection.statements.last().unwrap(),
            &("ROLLBACK;".to_string(), None)
        );
        assert!(
            !connection
                .statements
                .iter()
                .any(|(sql, _)| sql == "COMMIT;")
        );
    }

    #[tokio::test]
    async fn general_owner_migration_reports_original_failure_before_rollback_failure() {
        let mut connection = MigrationConnectionDouble {
            fail_prefix: Some("ALTER TABLE"),
            rollback_fails: true,
            ..Default::default()
        };
        let e = migrate_general_owners_on(&mut connection, &[])
            .await
            .unwrap_err();
        assert_eq!(
            e.to_string(),
            "query refused: migration detail; rollback failed: rollback refused"
        );
        assert_eq!(
            connection.statements.last().unwrap(),
            &("ROLLBACK;".to_string(), None)
        );
        assert!(
            !connection
                .statements
                .iter()
                .any(|(statement, _)| statement == "COMMIT;")
        );
    }

    #[tokio::test]
    async fn general_owner_migration_refuses_bad_or_concurrently_changed_schema() {
        for fail_check in [1, 2] {
            let mut connection = MigrationConnectionDouble {
                fail_check: Some(fail_check),
                ..Default::default()
            };
            assert_eq!(
                migrate_general_owners_on(&mut connection, &[])
                    .await
                    .unwrap_err()
                    .to_string(),
                "legacy schema required"
            );

            if fail_check == 1 {
                assert!(connection.statements.is_empty());
            } else {
                assert_eq!(connection.checks, vec![0, 2]);
                assert_eq!(
                    connection.statements.last().unwrap(),
                    &("ROLLBACK;".to_string(), None)
                );
                assert_eq!(connection.statements.len(), 3);
            }
        }
    }

    #[rstest]
    fn test_postgres_connect_options_toml_round_trip() {
        let config: PostgresConnectOptions = toml::from_str(
            r#"
host = "localhost"
port = 5432
username = "nautilus"
password = "secret"
database = "nautilus"
"#,
        )
        .unwrap();

        assert_eq!(config.host, "localhost");
        assert_eq!(config.port, 5432);
        assert_eq!(config.username, "nautilus");
        assert_eq!(config.database, "nautilus");
    }

    #[rstest]
    fn test_split_sql_statements_basic() {
        let sql = "CREATE TABLE a (id INT); CREATE TABLE b (id INT);";
        assert_eq!(
            split_sql_statements(sql),
            vec!["CREATE TABLE a (id INT);", "CREATE TABLE b (id INT);"]
        );
    }

    #[rstest]
    fn test_split_sql_statements_ignores_semicolon_in_line_comment() {
        // Regression: a `;` inside a `--` comment must not split the following statement
        let sql = "\
-- start points; a later run re-validates them.
ALTER TABLE pool_snapshot ADD COLUMN IF NOT EXISTS validation_state TEXT;";
        assert_eq!(
            split_sql_statements(sql),
            vec!["ALTER TABLE pool_snapshot ADD COLUMN IF NOT EXISTS validation_state TEXT;"]
        );
    }

    #[rstest]
    fn test_split_sql_statements_keeps_code_before_trailing_comment() {
        let sql = "CREATE TABLE a (\n  id INT,  -- REFERENCES x;\n  name TEXT\n);";
        assert_eq!(
            split_sql_statements(sql),
            vec!["CREATE TABLE a (\n  id INT,  \n  name TEXT\n);"]
        );
    }

    #[rstest]
    fn test_split_sql_statements_keeps_dollar_quoted_body_intact() {
        // The guarded column migrations are `DO $$ ... $$` blocks whose bodies carry their own
        // semicolons; splitting on those would hand Postgres a fragment.
        let sql = "\
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE column_name = 'avg_px') THEN
        ALTER TABLE \"order\" ALTER COLUMN avg_px TYPE NUMERIC;
    END IF;
END $$;
SELECT 1;";
        let statements = split_sql_statements(sql);

        assert_eq!(statements.len(), 2);
        assert!(statements[0].starts_with("DO $$"));
        assert!(statements[0].ends_with("END $$;"));
        assert!(statements[0].contains("ALTER COLUMN avg_px TYPE NUMERIC;"));
        assert_eq!(statements[1], "SELECT 1;");
    }

    #[rstest]
    fn test_split_sql_statements_ignores_semicolon_in_string_literal() {
        let sql = "INSERT INTO t VALUES ('a;b'); SELECT 1;";
        assert_eq!(
            split_sql_statements(sql),
            vec!["INSERT INTO t VALUES ('a;b');", "SELECT 1;"]
        );
    }

    #[rstest]
    fn test_split_sql_statements_drops_comment_only_lines() {
        let sql =
            "------------------- ENUMS -------------------\nCREATE TYPE x AS ENUM ('A', 'B');";
        assert_eq!(
            split_sql_statements(sql),
            vec!["CREATE TYPE x AS ENUM ('A', 'B');"]
        );
    }
}
