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
