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
    connect_pg, drop_postgres, get_postgres_connect_options, init_postgres, migrate_general_owners,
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

#[cfg(test)]
mod tests {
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
