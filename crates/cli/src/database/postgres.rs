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

use nautilus_infrastructure::sql::pg::{
    CacheOwnerAssignment, connect_pg, drop_postgres, get_postgres_connect_options, init_postgres,
    migrate_cache_owners, migrate_general_owners,
};
use nautilus_model::identifiers::TraderId;
use serde::Deserialize;
use sqlx::{Connection, postgres::PgConnection};

use crate::opt::{DatabaseCommand, DatabaseOpt};

/// Executes database management commands for PostgreSQL operations.
///
/// This function handles database initialization, schema setup, and database
/// dropping operations based on the provided command options.
///
/// # Errors
///
/// Returns an error if:
/// - Database connection fails
/// - Schema initialization fails
/// - Database dropping operation fails
/// - Any PostgreSQL operation encounters an error
pub(crate) async fn run_database_command(opt: DatabaseOpt) -> anyhow::Result<()> {
    let command = opt.command.clone();

    match command {
        DatabaseCommand::MigrateGeneral(config) => {
            let owners = parse_general_owners(&std::fs::read(&config.owners)?)?;
            let options = get_postgres_connect_options(
                config.host,
                config.port,
                config.username,
                config.password,
                config.database,
            );
            let mut connection = PgConnection::connect_with(&options.into()).await?;
            migrate_general_owners(&mut connection, &owners).await?;
        }
        DatabaseCommand::MigrateCache(config) => {
            let owners = parse_cache_owners(&std::fs::read(&config.owners)?)?;
            let options = get_postgres_connect_options(
                config.host,
                config.port,
                config.username,
                config.password,
                config.database,
            );
            let mut connection = PgConnection::connect_with(&options.into()).await?;
            migrate_cache_owners(&mut connection, &owners).await?;
        }
        DatabaseCommand::Init(config) => {
            let pg_connect_options = get_postgres_connect_options(
                config.host,
                config.port,
                config.username,
                config.password,
                config.database,
            );
            log::info!(
                "Connecting to Postgres at {}",
                pg_connect_options.connection_string_masked()
            );

            let pg = connect_pg(pg_connect_options.clone().into()).await?;
            log::info!("Connected");

            init_postgres(
                &pg,
                pg_connect_options.database,
                pg_connect_options.password,
                config.schema,
            )
            .await?;
        }
        DatabaseCommand::Drop(config) => {
            let pg_connect_options = get_postgres_connect_options(
                config.host,
                config.port,
                config.username,
                config.password,
                config.database,
            );
            log::info!(
                "Connecting to Postgres at {}",
                pg_connect_options.connection_string_masked()
            );

            let pg = connect_pg(pg_connect_options.clone().into()).await?;
            log::info!("Connected");

            drop_postgres(&pg, pg_connect_options.database).await?;
        }
    }
    Ok(())
}

fn parse_general_owners(data: &[u8]) -> anyhow::Result<Vec<(String, TraderId)>> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Owner {
        key: String,
        trader_id: String,
    }
    let entries: Vec<Owner> = serde_json::from_slice(data)?;
    let mut keys = std::collections::HashSet::new();
    let mut owners = Vec::with_capacity(entries.len());
    for entry in entries {
        if !keys.insert(entry.key.clone()) {
            anyhow::bail!("duplicate general owner key: {:?}", entry.key);
        }
        owners.push((entry.key, TraderId::new_checked(entry.trader_id)?));
    }
    Ok(owners)
}

fn parse_cache_owners(data: &[u8]) -> anyhow::Result<Vec<CacheOwnerAssignment>> {
    let entries: Vec<CacheOwnerAssignment> = serde_json::from_slice(data)?;
    let mut keys = std::collections::HashSet::new();
    for entry in &entries {
        anyhow::ensure!(
            matches!(
                entry.table.as_str(),
                "account"
                    | "account_event"
                    | "client"
                    | "strategy"
                    | "currency"
                    | "instrument"
                    | "order"
                    | "order_event"
                    | "order_position_index"
                    | "position_event"
                    | "position"
                    | "trade"
                    | "quote"
                    | "bar"
                    | "signal"
                    | "custom"
            ),
            "unknown or already-owned cache table {:?}",
            entry.table
        );
        anyhow::ensure!(
            keys.insert((&entry.table, &entry.key)),
            "duplicate cache owner entry for {} {:?}",
            entry.table,
            entry.key
        );
        anyhow::ensure!(
            !entry.traders.is_empty(),
            "empty owners for {} {:?}",
            entry.table,
            entry.key
        );
        let mut traders = std::collections::HashSet::new();
        for trader in &entry.traders {
            TraderId::new_checked(trader)?;
            anyhow::ensure!(
                traders.insert(trader),
                "duplicate owner {trader} for {} {:?}",
                entry.table,
                entry.key
            );
        }
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {

    #[test]
    fn cache_manifest_requires_known_tables_unique_rows_and_checked_owners() {
        assert!(parse_cache_owners(b"[]").unwrap().is_empty());
        let owners = parse_cache_owners(
            br#"[{"table":"position_event","key":"101","traders":["A-001","B-001"]}]"#,
        )
        .unwrap();
        assert_eq!(owners[0].table, "position_event");
        assert_eq!(owners[0].key, "101");
        assert_eq!(owners[0].traders, vec!["A-001", "B-001"]);
        for invalid in [
            br#"[{"table":"unknown","key":"1","traders":["A-001"]}]"#.as_slice(),
            br#"[{"table":"general","key":"1","traders":["A-001"]}]"#.as_slice(),
            br#"[{"table":"currency","key":"USD","traders":[]}]"#.as_slice(),
            br#"[{"table":"currency","key":"USD","traders":["invalid"]}]"#.as_slice(),
            br#"[{"table":"currency","key":"USD","traders":["A-001","A-001"]}]"#.as_slice(),
            br#"[{"table":"currency","key":"USD","traders":["A-001"]},{"table":"currency","key":"USD","traders":["B-001"]}]"#.as_slice(),
            br#"[{"table":"currency","key":"USD","traders":["A-001"],"extra":1}]"#.as_slice(),
        ] {
            assert!(parse_cache_owners(invalid).is_err());
        }
    }

    #[test]
    fn migrate_cache_cli_requires_manifest_and_preserves_connection_flags() {
        use clap::Parser;
        let opt = DatabaseOpt::try_parse_from([
            "database",
            "migrate-cache",
            "--owners",
            "owners.json",
            "--host",
            "host",
            "--port",
            "5433",
            "--username",
            "user",
            "--password",
            "secret",
            "--database",
            "database",
        ])
        .unwrap();
        let DatabaseCommand::MigrateCache(config) = opt.command else {
            panic!("migrate-cache required");
        };
        assert_eq!(config.owners, std::path::PathBuf::from("owners.json"));
        assert_eq!(config.host.as_deref(), Some("host"));
        assert_eq!(config.port, Some(5433));
        assert_eq!(config.username.as_deref(), Some("user"));
        assert_eq!(config.password.as_deref(), Some("secret"));
        assert_eq!(config.database.as_deref(), Some("database"));
        assert!(DatabaseOpt::try_parse_from(["database", "migrate-cache"]).is_err());
    }

    use rstest::rstest;

    use super::*;

    #[rstest]
    fn general_manifest_requires_unique_keys_and_checked_owners() {
        assert!(parse_general_owners(br#"[]"#).unwrap().is_empty());
        let owners = parse_general_owners(br#"[{"key":"","trader_id":"TESTER-000"}]"#).unwrap();
        assert_eq!(owners, vec![(String::new(), TraderId::from("TESTER-000"))]);

        for invalid in [
            br#"[{"key":"a","trader_id":"invalid"}]"#.as_slice(),
            br#"[{"key":"a","trader_id":"TESTER-000","extra":1}]"#.as_slice(),
            br#"[{"key":"a","trader_id":"TESTER-000"},{"key":"a","trader_id":"OTHER-001"}]"#
                .as_slice(),
        ] {
            assert!(parse_general_owners(invalid).is_err());
        }
    }
}
