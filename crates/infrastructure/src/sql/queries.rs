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

use ahash::AHashMap;
use nautilus_common::signal::Signal;
use nautilus_model::{
    accounts::AccountAny,
    data::{Bar, CustomData, DataType, HasTsInit, QuoteTick, TradeTick},
    events::{
        AccountState, OrderEvent, OrderEventAny, OrderFilled, OrderInitialized, OrderSnapshot,
        position::snapshot::PositionSnapshot,
    },
    identifiers::{AccountId, ClientId, ClientOrderId, InstrumentId, PositionId, TraderId},
    instruments::{Instrument, InstrumentAny},
    orders::OrderAny,
    position::Position,
    types::{AccountBalance, Currency, MarginBalance},
};
use sqlx::{PgPool, Postgres, Row, Transaction};

use super::models::{
    orders::OrderSnapshotModel, positions::PositionSnapshotModel, types::SignalModel,
};
use crate::sql::models::{
    accounts::AccountEventModel,
    data::{BarModel, QuoteTickModel, TradeTickModel},
    enums::{
        AggregationSourceModel, AggressorSideModel, AssetClassModel, BarAggregationModel,
        CurrencyTypeModel, PriceTypeModel, TrailingOffsetTypeModel,
    },
    general::{GeneralRow, OrderEventOrderClientIdCombination, OrderPositionIndexRow},
    instruments::InstrumentAnyModel,
    orders::{OrderEventAnyModel, OrderFilledModel},
    types::CurrencyModel,
};

#[derive(Debug)]
pub struct DatabaseQueries;

#[async_trait::async_trait]
trait GeneralConnection {
    async fn owner_keys(&self, statement: &str) -> anyhow::Result<Vec<(String, String)>>;
    async fn upsert(
        &self,
        statement: &str,
        trader_id: &TraderId,
        key: &str,
        value: &[u8],
    ) -> anyhow::Result<()>;
    async fn documents(
        &self,
        statement: &str,
        trader_id: &TraderId,
    ) -> anyhow::Result<Vec<GeneralRow>>;
    async fn value(
        &self,
        statement: &str,
        trader_id: &TraderId,
        key: &str,
    ) -> anyhow::Result<Option<Vec<u8>>>;
    async fn delete(&self, statement: &str, trader_id: &TraderId, key: &str)
    -> anyhow::Result<u64>;
    async fn key_names(&self, statement: &str, trader_id: &TraderId)
    -> anyhow::Result<Vec<String>>;
}

#[async_trait::async_trait]
impl GeneralConnection for PgPool {
    async fn owner_keys(&self, statement: &str) -> anyhow::Result<Vec<(String, String)>> {
        Ok(sqlx::query_as(sqlx::AssertSqlSafe(statement))
            .fetch_all(self)
            .await?)
    }

    async fn value(
        &self,
        statement: &str,
        trader_id: &TraderId,
        key: &str,
    ) -> anyhow::Result<Option<Vec<u8>>> {
        Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(statement))
            .bind(trader_id.as_str())
            .bind(key)
            .fetch_optional(self)
            .await?)
    }

    async fn delete(
        &self,
        statement: &str,
        trader_id: &TraderId,
        key: &str,
    ) -> anyhow::Result<u64> {
        Ok(sqlx::query(sqlx::AssertSqlSafe(statement))
            .bind(trader_id.as_str())
            .bind(key)
            .execute(self)
            .await?
            .rows_affected())
    }

    async fn key_names(
        &self,
        statement: &str,
        trader_id: &TraderId,
    ) -> anyhow::Result<Vec<String>> {
        Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(statement))
            .bind(trader_id.as_str())
            .fetch_all(self)
            .await?)
    }

    async fn upsert(
        &self,
        statement: &str,
        trader_id: &TraderId,
        key: &str,
        value: &[u8],
    ) -> anyhow::Result<()> {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .bind(trader_id.as_str())
            .bind(key)
            .bind(value)
            .execute(self)
            .await?;
        Ok(())
    }

    async fn documents(
        &self,
        statement: &str,
        trader_id: &TraderId,
    ) -> anyhow::Result<Vec<GeneralRow>> {
        Ok(
            sqlx::query_as::<_, GeneralRow>(sqlx::AssertSqlSafe(statement))
                .bind(trader_id.as_str())
                .fetch_all(self)
                .await?,
        )
    }
}

async fn add_general_on(
    connection: &impl GeneralConnection,
    trader_id: &TraderId,
    key: &str,
    value: &[u8],
) -> anyhow::Result<()> {
    connection.upsert(
        "INSERT INTO public.general(trader_id,id,value) VALUES($1,$2,$3) ON CONFLICT(trader_id,id) DO UPDATE SET value=EXCLUDED.value",
        trader_id, key, value,
    ).await
}

async fn load_general_on(
    connection: &impl GeneralConnection,
    trader_id: &TraderId,
) -> anyhow::Result<AHashMap<String, Vec<u8>>> {
    let rows = connection
        .documents(
            "SELECT trader_id,id,value FROM public.general WHERE trader_id=$1",
            trader_id,
        )
        .await?;
    let mut documents = AHashMap::new();

    for row in rows {
        documents.insert(row.id, row.value);
    }
    Ok(documents)
}

async fn load_one_general_on(
    connection: &impl GeneralConnection,
    trader_id: &TraderId,
    key: &str,
) -> anyhow::Result<Option<Vec<u8>>> {
    connection
        .value(
            "SELECT value FROM public.general WHERE trader_id=$1 AND id=$2",
            trader_id,
            key,
        )
        .await
}

async fn delete_general_on(
    connection: &impl GeneralConnection,
    trader_id: &TraderId,
    key: &str,
) -> anyhow::Result<u64> {
    connection
        .delete(
            "DELETE FROM public.general WHERE trader_id=$1 AND id=$2",
            trader_id,
            key,
        )
        .await
}

async fn keys_general_on(
    connection: &impl GeneralConnection,
    trader_id: &TraderId,
    prefix: &str,
) -> anyhow::Result<Vec<String>> {
    let mut keys = connection
        .key_names(
            "SELECT id FROM public.general WHERE trader_id=$1",
            trader_id,
        )
        .await?;
    keys.retain(|key| key.starts_with(prefix));
    keys.sort();
    keys.dedup();
    Ok(keys)
}

async fn all_general_keys_on(
    connection: &impl GeneralConnection,
    prefix: &str,
) -> anyhow::Result<Vec<(TraderId, String)>> {
    let rows = connection
        .owner_keys("SELECT trader_id,id FROM public.general")
        .await?;
    let mut keys = Vec::new();

    for (owner, key) in rows {
        let Ok(owner) = TraderId::new_checked(owner) else {
            continue;
        };

        if key.starts_with(prefix) {
            keys.push((owner, key));
        }
    }
    keys.sort_by(|left, right| {
        left.0
            .as_str()
            .cmp(right.0.as_str())
            .then_with(|| left.1.cmp(&right.1))
    });
    keys.dedup();
    Ok(keys)
}

#[derive(Debug, Clone, Copy)]
struct CacheOwnedQuery {
    statement: &'static str,
    trader_id: TraderId,
}

fn add_currency_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: "INSERT INTO currency (trader_id, id, precision, iso4217, name, currency_type) VALUES ($1, $2, $3, $4, $5, $6::currency_type) ON CONFLICT (trader_id, id) DO NOTHING",
        trader_id,
    }
}

fn load_currencies_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: "SELECT * FROM currency WHERE trader_id = $1 ORDER BY id ASC",
        trader_id,
    }
}

fn load_currency_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: "SELECT * FROM currency WHERE trader_id = $1 AND id = $2",
        trader_id,
    }
}

fn add_instrument_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            INSERT INTO "instrument" (
                trader_id, id, kind, raw_symbol, base_currency, underlying, quote_currency, settlement_currency, isin, asset_class, exchange,
                strategy_type, multiplier, option_kind, is_inverse, strike_price, activation_ns, expiration_ns, price_precision, size_precision,
                price_increment, size_increment, maker_fee, taker_fee, margin_init, margin_maint, lot_size, max_quantity, min_quantity, max_notional,
                min_notional, max_price, min_price, ts_init, ts_event, created_at, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::asset_class, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, $35, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            ON CONFLICT (trader_id, id)
            DO UPDATE
            SET
                kind = $3, raw_symbol = $4, base_currency= $5, underlying = $6, quote_currency = $7, settlement_currency = $8, isin = $9, asset_class = $10, exchange = $11,
                 strategy_type = $12, multiplier = $13, option_kind = $14, is_inverse = $15, strike_price = $16, activation_ns = $17, expiration_ns = $18 , price_precision = $19, size_precision = $20,
                 price_increment = $21, size_increment = $22, maker_fee = $23, taker_fee = $24, margin_init = $25, margin_maint = $26, lot_size = $27, max_quantity = $28,
                 min_quantity = $29, max_notional = $30, min_notional = $31, max_price = $32, min_price = $33, ts_init = $34,  ts_event = $35, updated_at = CURRENT_TIMESTAMP
            "#,
        trader_id,
    }
}

fn load_instrument_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: "SELECT * FROM instrument WHERE trader_id = $1 AND id = $2",
        trader_id,
    }
}

fn load_instruments_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: "SELECT * FROM instrument WHERE trader_id = $1",
        trader_id,
    }
}

fn add_order_snapshot_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            INSERT INTO "order" (
                id, trader_id, strategy_id, instrument_id, client_order_id, venue_order_id, position_id,
                account_id, last_trade_id, order_type, order_side, quantity, price, trigger_price,
                trigger_type, limit_offset, trailing_offset, trailing_offset_type, time_in_force,
                expire_time, filled_qty, liquidity_side, avg_px, slippage, commissions, status,
                is_post_only, is_reduce_only, is_quote_quantity, display_qty, emulation_trigger,
                trigger_instrument_id, contingency_type, order_list_id, linked_order_ids,
                parent_order_id, exec_algorithm_id, exec_algorithm_params, exec_spawn_id, tags, init_id, ts_init, ts_last,
                activation_price, created_at, updated_at
            ) VALUES (
                $1, $2, $3, $4, $1, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16,
                $17::TRAILING_OFFSET_TYPE, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28,
                $29, $30, $31, $32, $33, $34, $35, $36, $37, $38, $39, $40, $41, $42, $43,
                CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
            )
            ON CONFLICT (trader_id, id)
            DO UPDATE SET
                trader_id = $2,
                strategy_id = $3,
                instrument_id = $4,
                venue_order_id = $5,
                position_id = $6,
                account_id = $7,
                last_trade_id = $8,
                order_type = $9,
                order_side = $10,
                quantity = $11,
                price = $12,
                trigger_price = $13,
                trigger_type = $14,
                limit_offset = $15,
                trailing_offset = $16,
                trailing_offset_type = $17::TRAILING_OFFSET_TYPE,
                time_in_force = $18,
                expire_time = $19,
                filled_qty = $20,
                liquidity_side = $21,
                avg_px = $22,
                slippage = $23,
                commissions = $24,
                status = $25,
                is_post_only = $26,
                is_reduce_only = $27,
                is_quote_quantity = $28,
                display_qty = $29,
                emulation_trigger = $30,
                trigger_instrument_id = $31,
                contingency_type = $32,
                order_list_id = $33,
                linked_order_ids = $34,
                parent_order_id = $35,
                exec_algorithm_id = $36,
                exec_algorithm_params = $37,
                exec_spawn_id = $38,
                tags = $39,
                init_id = $40,
                ts_init = $41,
                ts_last = $42,
                activation_price = $43,
                updated_at = CURRENT_TIMESTAMP
        "#,
        trader_id,
    }
}

fn load_order_snapshot_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"SELECT * FROM "order" WHERE trader_id = $1 AND client_order_id = $2"#,
        trader_id,
    }
}

fn add_position_snapshot_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            INSERT INTO "position" (
                id, trader_id, strategy_id, instrument_id, account_id, opening_order_id, closing_order_id, entry, side, signed_qty, quantity, peak_qty,
                quote_currency, base_currency, settlement_currency, avg_px_open, avg_px_close, realized_return, realized_pnl, unrealized_pnl, commissions,
                duration_ns, ts_opened, ts_closed, ts_init, ts_last, replay_state, created_at, updated_at
            ) VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20,
                $21, $22, $23, $24, $25, $26, $27, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
            )
            ON CONFLICT (trader_id, id)
            DO UPDATE
            SET
                trader_id = $2, strategy_id = $3, instrument_id = $4, account_id = $5, opening_order_id = $6, closing_order_id = $7, entry = $8, side = $9, signed_qty = $10, quantity = $11,
                peak_qty = $12, quote_currency = $13, base_currency = $14, settlement_currency = $15, avg_px_open = $16, avg_px_close = $17, realized_return = $18, realized_pnl = $19, unrealized_pnl = $20,
                commissions = $21, duration_ns = $22, ts_opened = $23, ts_closed = $24, ts_init = $25, ts_last = $26,
                replay_state = $27, updated_at = CURRENT_TIMESTAMP
        "#,
        trader_id,
    }
}

fn load_position_snapshot_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"SELECT * FROM "position" WHERE trader_id = $1 AND id = $2"#,
        trader_id,
    }
}

fn check_if_order_initialized_exists_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            SELECT EXISTS(SELECT 1 FROM "order_event" WHERE trader_id = $1 AND client_order_id = $2 AND kind = 'OrderInitialized')
        "#,
        trader_id,
    }
}

fn check_if_account_event_exists_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            SELECT EXISTS(SELECT 1 FROM "account_event" WHERE trader_id = $1 AND account_id = $2)
        "#,
        trader_id,
    }
}

fn add_order_event_client_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
                INSERT INTO "client" (trader_id, id) VALUES ($1, $2) ON CONFLICT (trader_id, id) DO NOTHING
            "#,
        trader_id,
    }
}

fn add_order_event_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            INSERT INTO "order_event" (
                id, kind, client_order_id, order_type, order_side, trader_id, client_id, reason, strategy_id, instrument_id, trade_id, currency, quantity, time_in_force, liquidity_side,
                post_only, reduce_only, quote_quantity, reconciliation, price, last_px, last_qty, trigger_price, trigger_type, limit_offset, trailing_offset,
                trailing_offset_type, expire_time, display_qty, emulation_trigger, trigger_instrument_id, contingency_type,
                order_list_id, linked_order_ids, parent_order_id,
                exec_algorithm_id, exec_spawn_id, venue_order_id, account_id, position_id, commission, ts_event, ts_init, activation_price, created_at, updated_at
            ) VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20,
                $21, $22, $23, $24, $25, $26::trailing_offset_type, $27, $28, $29, $30, $31, $32, $33, $34,
                $35, $36, $37, $38, $39, $40, $41, $42, $43, $44, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
            )
            ON CONFLICT (trader_id, id)
            DO UPDATE
            SET
                kind = $2, client_order_id = $3, order_type = $4, order_side=$5, trader_id = $6, client_id = $7, reason = $8, strategy_id = $9, instrument_id = $10, trade_id = $11, currency = $12,
                quantity = $13, time_in_force = $14, liquidity_side = $15, post_only = $16, reduce_only = $17, quote_quantity = $18, reconciliation = $19, price = $20, last_px = $21,
                last_qty = $22, trigger_price = $23, trigger_type = $24, limit_offset = $25, trailing_offset = $26, trailing_offset_type = $27, expire_time = $28, display_qty = $29,
                emulation_trigger = $30, trigger_instrument_id = $31, contingency_type = $32, order_list_id = $33, linked_order_ids = $34, parent_order_id = $35, exec_algorithm_id = $36,
                exec_spawn_id = $37, venue_order_id = $38, account_id = $39, position_id = $40, commission = $41, ts_event = $42, ts_init = $43, activation_price = $44, updated_at = CURRENT_TIMESTAMP

        "#,
        trader_id,
    }
}

fn load_order_events_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"SELECT * FROM "order_event" event WHERE trader_id = $1 AND event.client_order_id = $2 ORDER BY created_at ASC"#,
        trader_id,
    }
}

fn load_orders_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            SELECT DISTINCT client_order_id FROM "order_event" WHERE trader_id = $1
"#,
        trader_id,
    }
}

fn add_position_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"DELETE FROM "position_event" WHERE trader_id = $1 AND position_id = $2"#,
        trader_id,
    }
}

fn load_position_events_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            SELECT *
            FROM "position_event"
            WHERE trader_id = $1 AND position_id = $2
            ORDER BY event_sequence ASC
        "#,
        trader_id,
    }
}

fn load_positions_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            SELECT DISTINCT position_id
            FROM "position_event"
            WHERE trader_id = $1 ORDER BY position_id ASC
        "#,
        trader_id,
    }
}

fn insert_position_event_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            INSERT INTO "position_event" (
                id, kind, trader_id, strategy_id, instrument_id, client_order_id, venue_order_id,
                account_id, trade_id, currency, order_type, order_side, last_px, last_qty,
                liquidity_side, position_id, commission, ts_event, ts_init, created_at, updated_at
            ) VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17,
                $18, $19, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
            )
        "#,
        trader_id,
    }
}

fn add_account_metadata_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            INSERT INTO "account" (trader_id, id) VALUES ($1, $2) ON CONFLICT (trader_id, id) DO NOTHING
        "#,
        trader_id,
    }
}

fn add_account_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            INSERT INTO "account_event" (
                trader_id, id, kind, account_id, base_currency, balances, margins, is_reported, ts_event, ts_init, created_at, updated_at
            ) VALUES ($1,
                $2, $3, $4, $5, $6, $7, $8, $9, $10, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
            )
            ON CONFLICT (trader_id, id)
            DO UPDATE
            SET
                kind = $3, account_id = $4, base_currency = $5, balances = $6, margins = $7, is_reported = $8,
                ts_event = $9, ts_init = $10, updated_at = CURRENT_TIMESTAMP
        "#,
        trader_id,
    }
}

fn load_account_events_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"SELECT * FROM "account_event" WHERE trader_id = $1 AND account_id = $2 ORDER BY created_at ASC"#,
        trader_id,
    }
}

fn load_accounts_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            SELECT DISTINCT account_id FROM "account_event" WHERE trader_id = $1
"#,
        trader_id,
    }
}

fn add_trade_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            INSERT INTO "trade" (
                trader_id, instrument_id, price, quantity, aggressor_side, venue_trade_id,
                ts_event, ts_init, created_at, updated_at
            ) VALUES ($1,
                $2, $3, $4, $5::aggressor_side, $6, $7, $8, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
            )
            ON CONFLICT (trader_id, id)
            DO UPDATE
            SET
                instrument_id = $2, price = $3, quantity = $4, aggressor_side = $5, venue_trade_id = $6,
                ts_event = $7, ts_init = $8, updated_at = CURRENT_TIMESTAMP
        "#,
        trader_id,
    }
}

fn load_trades_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"SELECT * FROM "trade" WHERE trader_id = $1 AND instrument_id = $2 ORDER BY ts_event ASC"#,
        trader_id,
    }
}

fn add_quote_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            INSERT INTO "quote" (
                trader_id, instrument_id, bid_price, ask_price, bid_size, ask_size, ts_event, ts_init, created_at, updated_at
            ) VALUES ($1,
                $2, $3, $4, $5, $6, $7, $8, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
            )
            ON CONFLICT (trader_id, id)
            DO UPDATE
            SET
                instrument_id = $2, bid_price = $3, ask_price = $4, bid_size = $5, ask_size = $6,
                ts_event = $7, ts_init = $8, updated_at = CURRENT_TIMESTAMP
        "#,
        trader_id,
    }
}

fn load_quotes_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"SELECT * FROM "quote" WHERE trader_id = $1 AND instrument_id = $2 ORDER BY ts_event ASC"#,
        trader_id,
    }
}

fn add_bar_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            INSERT INTO "bar" (
                trader_id, instrument_id, step, bar_aggregation, price_type, aggregation_source, open, high, low, close, volume, ts_event, ts_init, created_at, updated_at
            ) VALUES ($1,
                $2, $3, $4::bar_aggregation, $5::price_type, $6::aggregation_source, $7, $8, $9, $10, $11, $12, $13, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
            )
            ON CONFLICT (trader_id, id)
            DO UPDATE
            SET
                instrument_id = $2, step = $3, bar_aggregation = $4::bar_aggregation, price_type = $5::price_type, aggregation_source = $6::aggregation_source,
                open = $7, high = $8, low = $9, close = $10, volume = $11, ts_event = $12, ts_init = $13, updated_at = CURRENT_TIMESTAMP
        "#,
        trader_id,
    }
}

fn load_bars_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"SELECT * FROM "bar" WHERE trader_id = $1 AND instrument_id = $2 ORDER BY ts_event ASC"#,
        trader_id,
    }
}

fn load_distinct_order_event_client_ids_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            SELECT DISTINCT ON (client_order_id)
                client_order_id AS "client_order_id",
                client_id AS "client_id"
            FROM "order_event"
            WHERE trader_id = $1 AND client_id IS NOT NULL
            ORDER BY client_order_id, created_at DESC
        "#,
        trader_id,
    }
}

fn index_order_position_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            INSERT INTO "order_position_index" (
                trader_id, client_order_id, position_id, created_at, updated_at
            ) VALUES ($1,
                $2, $3, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
            )
            ON CONFLICT (trader_id, client_order_id)
            DO UPDATE
            SET
                position_id = $3, updated_at = CURRENT_TIMESTAMP
        "#,
        trader_id,
    }
}

fn load_index_order_position_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            SELECT
                client_order_id AS "client_order_id",
                position_id AS "position_id"
            FROM "order_position_index" WHERE trader_id = $1
"#,
        trader_id,
    }
}

fn add_signal_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            INSERT INTO "signal" (
                trader_id, name, value, ts_event, ts_init, created_at, updated_at
            ) VALUES ($1,
                $2, $3, $4, $5, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
            )
            ON CONFLICT (trader_id, id)
            DO UPDATE
            SET
                name = $2, value = $3, ts_event = $4, ts_init = $5,
                updated_at = CURRENT_TIMESTAMP
        "#,
        trader_id,
    }
}

fn load_signals_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"SELECT * FROM "signal" WHERE trader_id = $1 AND name = $2 ORDER BY ts_init ASC"#,
        trader_id,
    }
}

fn add_custom_data_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"
            INSERT INTO "custom" (trader_id, data_type, metadata, identifier, value, ts_event, ts_init, created_at, updated_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            ON CONFLICT (trader_id, id)
            DO UPDATE SET
                data_type = EXCLUDED.data_type,
                metadata = EXCLUDED.metadata,
                identifier = EXCLUDED.identifier,
                value = EXCLUDED.value,
                ts_event = EXCLUDED.ts_event,
                ts_init = EXCLUDED.ts_init,
                updated_at = CURRENT_TIMESTAMP
        "#,
        trader_id,
    }
}

fn load_custom_data_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"SELECT value, ts_event, ts_init FROM "custom"
                   WHERE trader_id = $1 AND (data_type = $2 OR data_type = $3)
                     AND metadata = $4
                     AND identifier = $5
                   ORDER BY ts_init ASC"#,
        trader_id,
    }
}

fn load_custom_data_without_identifier_query(trader_id: TraderId) -> CacheOwnedQuery {
    CacheOwnedQuery {
        statement: r#"SELECT value, ts_event, ts_init FROM "custom"
                   WHERE trader_id = $1 AND (data_type = $2 OR data_type = $3)
                     AND metadata = $4
                     AND identifier = ''
                   ORDER BY ts_init ASC"#,
        trader_id,
    }
}

const TRADER_DELETE_STATEMENTS: &[&str] = &[
    "DELETE FROM public.\"general\" WHERE trader_id=$1",
    "DELETE FROM public.\"order_position_index\" WHERE trader_id=$1",
    "DELETE FROM public.\"order_event\" WHERE trader_id=$1",
    "DELETE FROM public.\"position_event\" WHERE trader_id=$1",
    "DELETE FROM public.\"order\" WHERE trader_id=$1",
    "DELETE FROM public.\"position\" WHERE trader_id=$1",
    "DELETE FROM public.\"account_event\" WHERE trader_id=$1",
    "DELETE FROM public.\"trade\" WHERE trader_id=$1",
    "DELETE FROM public.\"quote\" WHERE trader_id=$1",
    "DELETE FROM public.\"bar\" WHERE trader_id=$1",
    "DELETE FROM public.\"signal\" WHERE trader_id=$1",
    "DELETE FROM public.\"custom\" WHERE trader_id=$1",
    "DELETE FROM public.\"strategy\" WHERE trader_id=$1",
    "DELETE FROM public.\"client\" WHERE trader_id=$1",
    "DELETE FROM public.\"account\" WHERE trader_id=$1",
    "DELETE FROM public.\"instrument\" WHERE trader_id=$1",
    "DELETE FROM public.\"currency\" WHERE trader_id=$1",
    "DELETE FROM public.trader WHERE id=$1",
];
const TRADER_OWNERS_STATEMENT: &str = r#"SELECT trader_id FROM public."general" UNION ALL SELECT trader_id FROM public."order_position_index" UNION ALL SELECT trader_id FROM public."order_event" UNION ALL SELECT trader_id FROM public."position_event" UNION ALL SELECT trader_id FROM public."order" UNION ALL SELECT trader_id FROM public."position" UNION ALL SELECT trader_id FROM public."account_event" UNION ALL SELECT trader_id FROM public."trade" UNION ALL SELECT trader_id FROM public."quote" UNION ALL SELECT trader_id FROM public."bar" UNION ALL SELECT trader_id FROM public."signal" UNION ALL SELECT trader_id FROM public."custom" UNION ALL SELECT trader_id FROM public."strategy" UNION ALL SELECT trader_id FROM public."client" UNION ALL SELECT trader_id FROM public."account" UNION ALL SELECT trader_id FROM public."instrument" UNION ALL SELECT trader_id FROM public."currency" UNION ALL SELECT id AS trader_id FROM public.trader"#;

#[async_trait::async_trait]
trait TraderConnection: Send {
    async fn begin(&mut self) -> anyhow::Result<()>;
    async fn delete_owned(&mut self, statement: &str, trader_id: &TraderId) -> anyhow::Result<u64>;
    async fn commit(&mut self) -> anyhow::Result<()>;
    async fn rollback(&mut self) -> anyhow::Result<()>;
    async fn owner_ids(&mut self, statement: &str) -> anyhow::Result<Vec<String>>;
}

struct PostgresTraderConnection {
    connection: sqlx::pool::PoolConnection<Postgres>,
}

impl PostgresTraderConnection {
    async fn acquire(pool: &PgPool) -> anyhow::Result<Self> {
        let mut connection = Box::pin(pool.acquire()).await?;
        // A cancelled maintenance operation must never return its transaction to the pool.
        connection.close_on_drop();
        Ok(Self { connection })
    }
}

#[async_trait::async_trait]
impl TraderConnection for PostgresTraderConnection {
    async fn begin(&mut self) -> anyhow::Result<()> {
        sqlx::query("BEGIN").execute(&mut *self.connection).await?;
        Ok(())
    }

    async fn delete_owned(&mut self, statement: &str, trader_id: &TraderId) -> anyhow::Result<u64> {
        Ok(sqlx::query(sqlx::AssertSqlSafe(statement))
            .bind(trader_id.as_str())
            .execute(&mut *self.connection)
            .await?
            .rows_affected())
    }

    async fn commit(&mut self) -> anyhow::Result<()> {
        sqlx::query("COMMIT").execute(&mut *self.connection).await?;
        Ok(())
    }

    async fn rollback(&mut self) -> anyhow::Result<()> {
        sqlx::query("ROLLBACK")
            .execute(&mut *self.connection)
            .await?;
        Ok(())
    }

    async fn owner_ids(&mut self, statement: &str) -> anyhow::Result<Vec<String>> {
        Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(statement))
            .fetch_all(&mut *self.connection)
            .await?)
    }
}

async fn flush_trader_on(
    connection: &mut impl TraderConnection,
    trader_id: &TraderId,
) -> anyhow::Result<u64> {
    connection.begin().await?;
    let result: anyhow::Result<u64> = async {
        let mut deleted = 0_u64;
        for statement in TRADER_DELETE_STATEMENTS {
            deleted = deleted
                .checked_add(connection.delete_owned(statement, trader_id).await?)
                .ok_or_else(|| {
                    anyhow::anyhow!("trader flush removal count overflow for {trader_id}")
                })?;
        }
        connection.commit().await?;
        Ok(deleted)
    }
    .await;
    if let Err(original) = result {
        if let Err(error) = connection.rollback().await {
            anyhow::bail!(
                "failed to flush trader {trader_id}: {original:#}; rollback failed: {error}"
            );
        }
        return Err(original.context(format!("failed to flush trader {trader_id}")));
    }
    result
}

async fn traders_on(connection: &mut impl TraderConnection) -> anyhow::Result<Vec<TraderId>> {
    let mut traders = Vec::new();
    for owner in connection.owner_ids(TRADER_OWNERS_STATEMENT).await? {
        traders.push(
            TraderId::new_checked(&owner).map_err(|error| {
                anyhow::anyhow!("invalid stored trader owner {owner:?}: {error}")
            })?,
        );
    }
    traders.sort_by(|left, right| left.as_str().cmp(right.as_str()));
    traders.dedup();
    Ok(traders)
}

impl DatabaseQueries {
    /// Deletes all persisted rows owned by a trader in one transaction.
    ///
    /// # Errors
    ///
    /// Returns acquisition, transaction, deletion, count-overflow or commit errors.
    pub async fn flush_trader(pool: &PgPool, trader_id: &TraderId) -> anyhow::Result<u64> {
        let mut connection = PostgresTraderConnection::acquire(pool).await?;
        flush_trader_on(&mut connection, trader_id).await
    }

    /// Lists sorted unique owners holding any persisted cache state.
    ///
    /// # Errors
    ///
    /// Returns acquisition, query or invalid-owner errors.
    pub async fn traders(pool: &PgPool) -> anyhow::Result<Vec<TraderId>> {
        let mut connection = PostgresTraderConnection::acquire(pool).await?;
        traders_on(&mut connection).await
    }

    /// Lists stored owner/key pairs without selecting document values.
    ///
    /// # Errors
    ///
    /// Returns database query errors.
    pub async fn keys_general_all(
        pool: &PgPool,
        prefix: &str,
    ) -> anyhow::Result<Vec<(TraderId, String)>> {
        all_general_keys_on(pool, prefix).await
    }

    /// Truncates all tables in the cache database via the provided Postgres `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the TRUNCATE operation fails.
    pub async fn truncate(pool: &PgPool) -> anyhow::Result<()> {
        sqlx::query("SELECT truncate_all_tables()")
            .execute(pool)
            .await
            .map(|_| ())
            .map_err(|e| anyhow::anyhow!("Failed to truncate tables: {e}"))
    }

    /// Inserts a raw key-value entry into the `general` table via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the INSERT operation fails.
    pub async fn add(
        pool: &PgPool,
        trader_id: &TraderId,
        key: String,
        value: Vec<u8>,
    ) -> anyhow::Result<()> {
        add_general_on(pool, trader_id, &key, &value).await
    }

    /// Loads all entries from the `general` table via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SELECT operation fails.
    pub async fn load(
        pool: &PgPool,
        trader_id: &TraderId,
    ) -> anyhow::Result<AHashMap<String, Vec<u8>>> {
        load_general_on(pool, trader_id).await
    }

    /// Reads one trader-owned general document.
    ///
    /// # Errors
    ///
    /// Returns the database read error.
    pub async fn load_general(
        pool: &PgPool,
        trader_id: &TraderId,
        key: &str,
    ) -> anyhow::Result<Option<Vec<u8>>> {
        load_one_general_on(pool, trader_id, key).await
    }

    /// Deletes one trader-owned general document and returns its affected-row count.
    ///
    /// # Errors
    ///
    /// Returns the database deletion error.
    pub async fn delete_general(
        pool: &PgPool,
        trader_id: &TraderId,
        key: &str,
    ) -> anyhow::Result<u64> {
        delete_general_on(pool, trader_id, key).await
    }

    /// Lists sorted unique keys with a literal, case-sensitive prefix.
    ///
    /// # Errors
    ///
    /// Returns the database listing error.
    pub async fn keys_general(
        pool: &PgPool,
        trader_id: &TraderId,
        prefix: &str,
    ) -> anyhow::Result<Vec<String>> {
        keys_general_on(pool, trader_id, prefix).await
    }

    /// Inserts or ignores a `Currency` row via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the INSERT operation fails.
    pub async fn add_currency(
        pool: &PgPool,
        trader_id: &TraderId,
        currency: Currency,
    ) -> anyhow::Result<()> {
        let mut transaction = pool.begin().await?;
        sqlx::query("INSERT INTO public.trader (id) VALUES ($1) ON CONFLICT (id) DO NOTHING")
            .bind(trader_id.as_str())
            .execute(&mut *transaction)
            .await?;

        let query = add_currency_query(*trader_id);
        sqlx::query(query.statement)
            .bind(query.trader_id.as_str())
            .bind(currency.code.as_str())
            .bind(i32::from(currency.precision))
            .bind(i32::from(currency.iso4217))
            .bind(currency.name.as_str())
            .bind(CurrencyTypeModel(currency.currency_type))
            .execute(&mut *transaction)
            .await
            .map(|_| ())
            .map_err(|e| anyhow::anyhow!("Failed to insert into currency table: {e}"))?;
        transaction.commit().await?;
        Ok(())
    }

    /// Loads all `Currency` entries via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SELECT operation fails.
    pub async fn load_currencies(
        pool: &PgPool,
        trader_id: &TraderId,
    ) -> anyhow::Result<Vec<Currency>> {
        let query = load_currencies_query(*trader_id);
        sqlx::query_as::<_, CurrencyModel>(query.statement)
            .bind(query.trader_id.as_str())
            .fetch_all(pool)
            .await
            .map(|rows| rows.into_iter().map(|row| row.0).collect())
            .map_err(|e| anyhow::anyhow!("Failed to load currencies: {e}"))
    }

    /// Loads a single `Currency` entry by `code` via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SELECT operation fails.
    pub async fn load_currency(
        pool: &PgPool,
        trader_id: &TraderId,
        code: &str,
    ) -> anyhow::Result<Option<Currency>> {
        let query = load_currency_query(*trader_id);
        sqlx::query_as::<_, CurrencyModel>(query.statement)
            .bind(query.trader_id.as_str())
            .bind(code)
            .fetch_optional(pool)
            .await
            .map(|currency| currency.map(|row| row.0))
            .map_err(|e| anyhow::anyhow!("Failed to load currency: {e}"))
    }

    /// Inserts or updates an `InstrumentAny` entry via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the INSERT or UPDATE operation fails.
    pub async fn add_instrument(
        pool: &PgPool,
        trader_id: &TraderId,
        kind: &str,
        instrument: Box<dyn Instrument>,
    ) -> anyhow::Result<()> {
        let mut transaction = pool.begin().await?;
        sqlx::query("INSERT INTO public.trader (id) VALUES ($1) ON CONFLICT (id) DO NOTHING")
            .bind(trader_id.as_str())
            .execute(&mut *transaction)
            .await?;

        let query = add_instrument_query(*trader_id);
        sqlx::query(query.statement)
            .bind(query.trader_id.as_str())
            .bind(instrument.id().to_string())
            .bind(kind)
            .bind(instrument.raw_symbol().to_string())
            .bind(instrument.base_currency().map(|x| x.code.as_str()))
            .bind(instrument.underlying().map(|x| x.to_string()))
            .bind(instrument.quote_currency().code.as_str())
            .bind(instrument.settlement_currency().code.as_str())
            .bind(instrument.isin().map(|x| x.to_string()))
            .bind(AssetClassModel(instrument.asset_class()))
            .bind(instrument.exchange().map(|x| x.to_string()))
            .bind(instrument.strategy_type().map(|x| x.to_string()))
            .bind(instrument.multiplier().to_string())
            .bind(instrument.option_kind().map(|x| x.to_string()))
            .bind(instrument.is_inverse())
            .bind(instrument.strike_price().map(|x| x.to_string()))
            .bind(instrument.activation_ns().map(|x| x.to_string()))
            .bind(instrument.expiration_ns().map(|x| x.to_string()))
            .bind(i32::from(instrument.price_precision()))
            .bind(i32::from(instrument.size_precision()))
            .bind(instrument.price_increment().to_string())
            .bind(instrument.size_increment().to_string())
            .bind(instrument.maker_fee().to_string())
            .bind(instrument.taker_fee().to_string())
            .bind(instrument.margin_init().to_string())
            .bind(instrument.margin_maint().to_string())
            .bind(instrument.lot_size().map(|x| x.to_string()))
            .bind(instrument.max_quantity().map(|x| x.to_string()))
            .bind(instrument.min_quantity().map(|x| x.to_string()))
            .bind(instrument.max_notional().map(|x| x.to_string()))
            .bind(instrument.min_notional().map(|x| x.to_string()))
            .bind(instrument.max_price().map(|x| x.to_string()))
            .bind(instrument.min_price().map(|x| x.to_string()))
            .bind(instrument.ts_init().to_string())
            .bind(instrument.ts_event().to_string())
            .execute(&mut *transaction)
            .await
            .map(|_| ())
            .map_err(|e| {
                anyhow::anyhow!(
                    "Failed to insert item {} into instrument table: {:?}",
                    instrument.id(),
                    e
                )
            })?;
        transaction.commit().await?;
        Ok(())
    }

    /// Loads a single `InstrumentAny` entry by `instrument_id` via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SELECT operation fails.
    pub async fn load_instrument(
        pool: &PgPool,
        trader_id: &TraderId,
        instrument_id: &InstrumentId,
    ) -> anyhow::Result<Option<InstrumentAny>> {
        let query = load_instrument_query(*trader_id);
        sqlx::query_as::<_, InstrumentAnyModel>(query.statement)
            .bind(query.trader_id.as_str())
            .bind(instrument_id.to_string())
            .fetch_optional(pool)
            .await
            .map(|instrument| instrument.map(|row| row.0))
            .map_err(|e| {
                anyhow::anyhow!("Failed to load instrument with id {instrument_id},error is: {e}")
            })
    }

    /// Loads all `InstrumentAny` entries via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SELECT operation fails.
    pub async fn load_instruments(
        pool: &PgPool,
        trader_id: &TraderId,
    ) -> anyhow::Result<Vec<InstrumentAny>> {
        let query = load_instruments_query(*trader_id);
        sqlx::query_as::<_, InstrumentAnyModel>(query.statement)
            .bind(query.trader_id.as_str())
            .fetch_all(pool)
            .await
            .map(|rows| rows.into_iter().map(|row| row.0).collect())
            .map_err(|e| anyhow::anyhow!("Failed to load instruments: {e}"))
    }

    /// Inserts an `OrderInitialized` event via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL INSERT or UPDATE operation fails.
    pub async fn add_order(
        pool: &PgPool,
        trader_id: &TraderId,
        event: OrderInitialized,
        client_id: Option<ClientId>,
    ) -> anyhow::Result<()> {
        Self::add_order_event(pool, trader_id, Box::new(event), client_id).await
    }

    /// Inserts an `OrderSnapshot` entry via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL INSERT operation fails.
    ///
    /// # Panics
    ///
    /// Panics if serialization of `snapshot.exec_algorithm_params` fails.
    pub async fn add_order_snapshot(
        pool: &PgPool,
        trader_id: &TraderId,
        snapshot: OrderSnapshot,
    ) -> anyhow::Result<()> {
        let mut transaction = pool.begin().await?;

        // Insert trader if it does not exist
        // TODO remove this when node and trader initialization is implemented
        sqlx::query(
            r#"
            INSERT INTO "trader" (id) VALUES ($1) ON CONFLICT (id) DO NOTHING
            "#,
        )
        .bind(trader_id.as_str())
        .execute(&mut *transaction)
        .await
        .map(|_| ())
        .map_err(|e| anyhow::anyhow!("Failed to insert into trader table: {e}"))?;

        let query = add_order_snapshot_query(*trader_id);
        sqlx::query(query.statement)
            .bind(snapshot.client_order_id.to_string()) // Used for both id and client_order_id
            .bind(snapshot.trader_id.to_string())
            .bind(snapshot.strategy_id.to_string())
            .bind(snapshot.instrument_id.to_string())
            .bind(snapshot.venue_order_id.map(|x| x.to_string()))
            .bind(snapshot.position_id.map(|x| x.to_string()))
            .bind(snapshot.account_id.map(|x| x.to_string()))
            .bind(snapshot.last_trade_id.map(|x| x.to_string()))
            .bind(snapshot.order_type.to_string())
            .bind(snapshot.order_side.to_string())
            .bind(snapshot.quantity.to_string())
            .bind(snapshot.price.map(|x| x.to_string()))
            .bind(snapshot.trigger_price.map(|x| x.to_string()))
            .bind(snapshot.trigger_type.map(|x| x.to_string()))
            .bind(snapshot.limit_offset.map(|x| x.to_string()))
            .bind(snapshot.trailing_offset.map(|x| x.to_string()))
            .bind(snapshot.trailing_offset_type.map(|x| x.to_string()))
            .bind(snapshot.time_in_force.to_string())
            .bind(snapshot.expire_time.map(|x| x.to_string()))
            .bind(snapshot.filled_qty.to_string())
            .bind(snapshot.liquidity_side.map(|x| x.to_string()))
            .bind(snapshot.avg_px)
            .bind(snapshot.slippage)
            .bind(
                snapshot
                    .commissions
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<String>>(),
            )
            .bind(snapshot.status.to_string())
            .bind(snapshot.is_post_only)
            .bind(snapshot.is_reduce_only)
            .bind(snapshot.is_quote_quantity)
            .bind(snapshot.display_qty.map(|x| x.to_string()))
            .bind(snapshot.emulation_trigger.map(|x| x.to_string()))
            .bind(snapshot.trigger_instrument_id.map(|x| x.to_string()))
            .bind(snapshot.contingency_type.map(|x| x.to_string()))
            .bind(snapshot.order_list_id.map(|x| x.to_string()))
            .bind(
                snapshot
                    .linked_order_ids
                    .map(|x| x.iter().map(ToString::to_string).collect::<Vec<String>>()),
            )
            .bind(snapshot.parent_order_id.map(|x| x.to_string()))
            .bind(snapshot.exec_algorithm_id.map(|x| x.to_string()))
            .bind(
                snapshot
                    .exec_algorithm_params
                    .map(|x| serde_json::to_value(x).unwrap()),
            )
            .bind(snapshot.exec_spawn_id.map(|x| x.to_string()))
            .bind(
                snapshot
                    .tags
                    .map(|x| x.iter().map(ToString::to_string).collect::<Vec<String>>()),
            )
            .bind(snapshot.init_id.to_string())
            .bind(snapshot.ts_init.to_string())
            .bind(snapshot.ts_last.to_string())
            .bind(snapshot.activation_price.map(|x| x.to_string()))
            .execute(&mut *transaction)
            .await
            .map(|_| ())
            .map_err(|e| anyhow::anyhow!("Failed to insert into order table: {e}"))?;

        transaction
            .commit()
            .await
            .map_err(|e| anyhow::anyhow!("Failed to commit transaction: {e}"))
    }

    /// Loads an `OrderSnapshot` entry by client order ID via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL SELECT or deserialization fails.
    pub async fn load_order_snapshot(
        pool: &PgPool,
        trader_id: &TraderId,
        client_order_id: &ClientOrderId,
    ) -> anyhow::Result<Option<OrderSnapshot>> {
        let query = load_order_snapshot_query(*trader_id);
        sqlx::query_as::<_, OrderSnapshotModel>(query.statement)
            .bind(query.trader_id.as_str())
            .bind(client_order_id.to_string())
            .fetch_optional(pool)
            .await
            .map(|model| model.map(|m| m.0))
            .map_err(|e| anyhow::anyhow!("Failed to load order snapshot: {e}"))
    }

    /// Inserts or updates a `PositionSnapshot` entry via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL INSERT or UPDATE operation fails, or if beginning the transaction fails.
    pub async fn add_position_snapshot(
        pool: &PgPool,
        trader_id: &TraderId,
        snapshot: PositionSnapshot,
    ) -> anyhow::Result<()> {
        let mut transaction = pool.begin().await?;

        // Insert trader if it does not exist
        // TODO remove this when node and trader initialization is implemented
        sqlx::query(
            r#"
            INSERT INTO "trader" (id) VALUES ($1) ON CONFLICT (id) DO NOTHING
        "#,
        )
        .bind(trader_id.as_str())
        .execute(&mut *transaction)
        .await
        .map(|_| ())
        .map_err(|e| anyhow::anyhow!("Failed to insert into trader table: {e}"))?;

        let query = add_position_snapshot_query(*trader_id);
        sqlx::query(query.statement)
            .bind(snapshot.position_id.to_string())
            .bind(snapshot.trader_id.to_string())
            .bind(snapshot.strategy_id.to_string())
            .bind(snapshot.instrument_id.to_string())
            .bind(snapshot.account_id.to_string())
            .bind(snapshot.opening_order_id.to_string())
            .bind(snapshot.closing_order_id.map(|x| x.to_string()))
            .bind(snapshot.entry.to_string())
            .bind(snapshot.side.to_string())
            .bind(snapshot.signed_qty)
            .bind(snapshot.quantity.to_string())
            .bind(snapshot.peak_qty.to_string())
            .bind(snapshot.quote_currency.to_string())
            .bind(snapshot.base_currency.map(|x| x.to_string()))
            .bind(snapshot.settlement_currency.to_string())
            .bind(snapshot.avg_px_open)
            .bind(snapshot.avg_px_close)
            .bind(snapshot.realized_return)
            .bind(snapshot.realized_pnl.map(|x| x.to_string()))
            .bind(snapshot.unrealized_pnl.map(|x| x.to_string()))
            .bind(
                snapshot
                    .commissions
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<String>>(),
            )
            .bind(snapshot.duration_ns.map(|x| x.to_string()))
            .bind(snapshot.ts_opened.to_string())
            .bind(snapshot.ts_closed.map(|x| x.to_string()))
            .bind(snapshot.ts_init.to_string())
            .bind(snapshot.ts_last.to_string())
            .bind(snapshot.replay_state)
            .execute(&mut *transaction)
            .await
            .map(|_| ())
            .map_err(|e| anyhow::anyhow!("Failed to insert into position table: {e}"))?;
        transaction
            .commit()
            .await
            .map_err(|e| anyhow::anyhow!("Failed to commit transaction: {e}"))
    }

    /// Loads a `PositionSnapshot` entry by `position_id` via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL SELECT or deserialization fails.
    pub async fn load_position_snapshot(
        pool: &PgPool,
        trader_id: &TraderId,
        position_id: &PositionId,
    ) -> anyhow::Result<Option<PositionSnapshot>> {
        let query = load_position_snapshot_query(*trader_id);
        sqlx::query_as::<_, PositionSnapshotModel>(query.statement)
            .bind(query.trader_id.as_str())
            .bind(position_id.to_string())
            .fetch_optional(pool)
            .await
            .map(|model| model.map(|m| m.0))
            .map_err(|e| anyhow::anyhow!("Failed to load position snapshot: {e}"))
    }

    /// Checks if an `OrderInitialized` event exists for the given `client_order_id` via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL SELECT operation fails.
    pub async fn check_if_order_initialized_exists(
        pool: &PgPool,
        trader_id: &TraderId,
        client_order_id: ClientOrderId,
    ) -> anyhow::Result<bool> {
        let query = check_if_order_initialized_exists_query(*trader_id);
        sqlx::query(query.statement)
            .bind(query.trader_id.as_str())
            .bind(client_order_id.to_string())
            .fetch_one(pool)
            .await
            .map(|row| row.get(0))
            .map_err(|e| anyhow::anyhow!("Failed to check if order initialized exists: {e}"))
    }

    /// Checks if any account event exists for the given `account_id` via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL SELECT operation fails.
    pub async fn check_if_account_event_exists(
        pool: &PgPool,
        trader_id: &TraderId,
        account_id: AccountId,
    ) -> anyhow::Result<bool> {
        let query = check_if_account_event_exists_query(*trader_id);
        sqlx::query(query.statement)
            .bind(query.trader_id.as_str())
            .bind(account_id.to_string())
            .fetch_one(pool)
            .await
            .map(|row| row.get(0))
            .map_err(|e| anyhow::anyhow!("Failed to check if account event exists: {e}"))
    }

    /// Inserts or updates an order event entry via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL INSERT or UPDATE operation fails.
    pub async fn add_order_event(
        pool: &PgPool,
        trader_id: &TraderId,
        order_event: Box<dyn OrderEvent>,
        client_id: Option<ClientId>,
    ) -> anyhow::Result<()> {
        let mut transaction = pool.begin().await?;

        // Insert trader if it does not exist
        // TODO remove this when node and trader initialization is implemented
        sqlx::query(
            r#"
            INSERT INTO "trader" (id) VALUES ($1) ON CONFLICT (id) DO NOTHING
        "#,
        )
        .bind(trader_id.as_str())
        .execute(&mut *transaction)
        .await
        .map(|_| ())
        .map_err(|e| anyhow::anyhow!("Failed to insert into trader table: {e}"))?;

        // Insert client if it does not exist
        // TODO remove this when client initialization is implemented
        if let Some(client_id) = client_id {
            let query = add_order_event_client_query(*trader_id);
            sqlx::query(query.statement)
                .bind(query.trader_id.as_str())
                .bind(client_id.to_string())
                .execute(&mut *transaction)
                .await
                .map(|_| ())
                .map_err(|e| anyhow::anyhow!("Failed to insert into client table: {e}"))?;
        }

        let query = add_order_event_query(*trader_id);
        sqlx::query(query.statement)
            .bind(order_event.id().to_string())
            .bind(order_event.type_name())
            .bind(order_event.client_order_id().to_string())
            .bind(order_event.order_type().map(|x| x.to_string()))
            .bind(order_event.order_side().map(|x| x.to_string()))
            .bind(order_event.trader_id().to_string())
            .bind(client_id.map(|x| x.to_string()))
            .bind(order_event.reason().map(|x| x.to_string()))
            .bind(order_event.strategy_id().to_string())
            .bind(order_event.instrument_id().to_string())
            .bind(order_event.trade_id().map(|x| x.to_string()))
            .bind(order_event.currency().map(|x| x.code.as_str()))
            .bind(order_event.quantity().map(|x| x.to_string()))
            .bind(order_event.time_in_force().map(|x| x.to_string()))
            .bind(order_event.liquidity_side().map(|x| x.to_string()))
            .bind(order_event.post_only())
            .bind(order_event.reduce_only())
            .bind(order_event.quote_quantity())
            .bind(order_event.reconciliation())
            .bind(order_event.price().map(|x| x.to_string()))
            .bind(order_event.last_px().map(|x| x.to_string()))
            .bind(order_event.last_qty().map(|x| x.to_string()))
            .bind(order_event.trigger_price().map(|x| x.to_string()))
            .bind(order_event.trigger_type().map(|x| x.to_string()))
            .bind(order_event.limit_offset().map(|x| x.to_string()))
            .bind(order_event.trailing_offset().map(|x| x.to_string()))
            .bind(
                order_event
                    .trailing_offset_type()
                    .map(TrailingOffsetTypeModel),
            )
            .bind(order_event.expire_time().map(|x| x.to_string()))
            .bind(order_event.display_qty().map(|x| x.to_string()))
            .bind(order_event.emulation_trigger().map(|x| x.to_string()))
            .bind(order_event.trigger_instrument_id().map(|x| x.to_string()))
            .bind(order_event.contingency_type().map(|x| x.to_string()))
            .bind(order_event.order_list_id().map(|x| x.to_string()))
            .bind(
                order_event
                    .linked_order_ids()
                    .map(|x| x.iter().map(ToString::to_string).collect::<Vec<String>>()),
            )
            .bind(order_event.parent_order_id().map(|x| x.to_string()))
            .bind(order_event.exec_algorithm_id().map(|x| x.to_string()))
            .bind(order_event.exec_spawn_id().map(|x| x.to_string()))
            .bind(order_event.venue_order_id().map(|x| x.to_string()))
            .bind(order_event.account_id().map(|x| x.to_string()))
            .bind(order_event.position_id().map(|x| x.to_string()))
            .bind(order_event.commission().map(|x| x.to_string()))
            .bind(order_event.ts_event().to_string())
            .bind(order_event.ts_init().to_string())
            .bind(order_event.activation_price().map(|x| x.to_string()))
            .execute(&mut *transaction)
            .await
            .map(|_| ())
            .map_err(|e| anyhow::anyhow!("Failed to insert into order_event table: {e}"))?;
        transaction
            .commit()
            .await
            .map_err(|e| anyhow::anyhow!("Failed to commit transaction: {e}"))
    }

    /// Loads all order events for a `client_order_id` via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL SELECT or deserialization fails.
    pub async fn load_order_events(
        pool: &PgPool,
        trader_id: &TraderId,
        client_order_id: &ClientOrderId,
    ) -> anyhow::Result<Vec<OrderEventAny>> {
        let query = load_order_events_query(*trader_id);
        sqlx::query_as::<_, OrderEventAnyModel>(query.statement)
            .bind(query.trader_id.as_str())
            .bind(client_order_id.to_string())
            .fetch_all(pool)
            .await
            .map(|rows| rows.into_iter().map(|row| row.0).collect())
            .map_err(|e| anyhow::anyhow!("Failed to load order events: {e}"))
    }

    /// Loads and assembles a complete `OrderAny` for a `client_order_id` via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if assembling events or SQL operations fail.
    ///
    pub async fn load_order(
        pool: &PgPool,
        trader_id: &TraderId,
        client_order_id: &ClientOrderId,
    ) -> anyhow::Result<Option<OrderAny>> {
        let order_events = Self::load_order_events(pool, trader_id, client_order_id).await;

        match order_events {
            Ok(order_events) => {
                if order_events.is_empty() {
                    return Ok(None);
                }
                let order = OrderAny::from_events(order_events).map_err(|e| {
                    anyhow::anyhow!("Failed to assemble order {client_order_id} from events: {e}")
                })?;
                Ok(Some(order))
            }
            Err(e) => anyhow::bail!("Failed to load order events: {e}"),
        }
    }

    /// Loads and assembles all `OrderAny` entries via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if loading events or SQL operations fail.
    ///
    pub async fn load_orders(pool: &PgPool, trader_id: &TraderId) -> anyhow::Result<Vec<OrderAny>> {
        let mut orders: Vec<OrderAny> = Vec::new();
        let query = load_orders_query(*trader_id);
        let client_order_ids: Vec<ClientOrderId> = sqlx::query(query.statement)
            .bind(query.trader_id.as_str())
            .fetch_all(pool)
            .await
            .map(|rows| {
                rows.into_iter()
                    .map(|row| ClientOrderId::from(row.get::<&str, _>(0)))
                    .collect()
            })
            .map_err(|e| anyhow::anyhow!("Failed to load order ids: {e}"))?;
        for id in client_order_ids {
            let order = Self::load_order(pool, trader_id, &id).await?;
            if let Some(order) = order {
                orders.push(order);
            }
        }
        Ok(orders)
    }

    /// Replaces the fill event log for a `position_id` via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the fill is invalid or if the SQL operations fail.
    pub async fn add_position(
        pool: &PgPool,
        trader_id: &TraderId,
        position_id: PositionId,
        event: &OrderFilled,
    ) -> anyhow::Result<()> {
        let event_position_id = Self::event_position_id(event)?;
        if event_position_id != position_id {
            anyhow::bail!(
                "Cannot persist position event {} for mismatched position_id: expected {}, was {}",
                event.event_id,
                position_id,
                event_position_id
            );
        }

        let mut transaction = pool.begin().await?;

        let query = add_position_query(*trader_id);
        sqlx::query(query.statement)
            .bind(query.trader_id.as_str())
            .bind(position_id.to_string())
            .execute(&mut *transaction)
            .await
            .map(|_| ())
            .map_err(|e| anyhow::anyhow!("Failed to delete position_event rows: {e}"))?;

        Self::insert_position_event(&mut transaction, trader_id, event).await?;
        transaction
            .commit()
            .await
            .map_err(|e| anyhow::anyhow!("Failed to commit transaction: {e}"))
    }

    /// Appends a fill event for a `Position` via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the fill is invalid or if the SQL operations fail.
    pub async fn update_position(
        pool: &PgPool,
        trader_id: &TraderId,
        event: &OrderFilled,
    ) -> anyhow::Result<()> {
        let mut transaction = pool.begin().await?;

        Self::insert_position_event(&mut transaction, trader_id, event).await?;
        transaction
            .commit()
            .await
            .map_err(|e| anyhow::anyhow!("Failed to commit transaction: {e}"))
    }

    /// Appends an `OrderFilled` event to the position event log via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL INSERT operation fails.
    pub async fn add_position_event(
        pool: &PgPool,
        trader_id: &TraderId,
        event: &OrderFilled,
    ) -> anyhow::Result<()> {
        let mut transaction = pool.begin().await?;

        Self::insert_position_event(&mut transaction, trader_id, event).await?;
        transaction
            .commit()
            .await
            .map_err(|e| anyhow::anyhow!("Failed to commit transaction: {e}"))
    }

    /// Loads all fill events for a `position_id` via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL SELECT or deserialization fails.
    pub async fn load_position_events(
        pool: &PgPool,
        trader_id: &TraderId,
        position_id: &PositionId,
    ) -> anyhow::Result<Vec<OrderFilled>> {
        let query = load_position_events_query(*trader_id);
        sqlx::query_as::<_, OrderFilledModel>(query.statement)
            .bind(query.trader_id.as_str())
            .bind(position_id.to_string())
            .fetch_all(pool)
            .await
            .map(|rows| rows.into_iter().map(|row| row.0).collect())
            .map_err(|e| anyhow::anyhow!("Failed to load position events: {e}"))
    }

    /// Loads and replays a complete `Position` for a `position_id` via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if loading events, loading instruments, or replaying fills fails.
    pub async fn load_position(
        pool: &PgPool,
        trader_id: &TraderId,
        position_id: &PositionId,
    ) -> anyhow::Result<Option<Position>> {
        if let Some(snapshot) = Self::load_position_snapshot(pool, trader_id, position_id).await?
            && let Some(replay_state) = snapshot.replay_state
        {
            return serde_json::from_value(replay_state)
                .map(Some)
                .map_err(|e| anyhow::anyhow!("Failed to decode position replay state: {e}"));
        }

        let fills = Self::load_position_events(pool, trader_id, position_id).await?;
        let Some((first_fill, remaining_fills)) = fills.split_first() else {
            return Ok(None);
        };
        let Some(instrument) =
            Self::load_instrument(pool, trader_id, &first_fill.instrument_id).await?
        else {
            log::error!(
                "Instrument not found for position {position_id}: {}",
                first_fill.instrument_id
            );
            return Ok(None);
        };

        let mut position = Position::new(&instrument, first_fill.clone());
        for fill in remaining_fills {
            if position.trade_ids().contains(&fill.trade_id) {
                anyhow::bail!(
                    "Duplicate fill event for position {position_id}: {}",
                    fill.trade_id
                );
            }
            position.apply(fill);
        }

        Ok(Some(position))
    }

    /// Loads and replays all `Position` entries via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if loading position IDs or replaying any position fails.
    pub async fn load_positions(
        pool: &PgPool,
        trader_id: &TraderId,
    ) -> anyhow::Result<Vec<Position>> {
        let query = load_positions_query(*trader_id);
        let position_ids: Vec<PositionId> = sqlx::query(query.statement)
            .bind(query.trader_id.as_str())
            .fetch_all(pool)
            .await
            .map(|rows| {
                rows.into_iter()
                    .map(|row| PositionId::from(row.get::<&str, _>(0)))
                    .collect()
            })
            .map_err(|e| anyhow::anyhow!("Failed to load position ids: {e}"))?;

        let mut positions = Vec::new();

        for id in position_ids {
            match Self::load_position(pool, trader_id, &id).await {
                Ok(Some(position)) => positions.push(position),
                Ok(None) => log::error!("Position not found: {id}"),
                Err(e) => log::error!("Failed to load position {id}: {e}"),
            }
        }

        Ok(positions)
    }

    async fn insert_position_event(
        transaction: &mut Transaction<'_, Postgres>,
        trader_id: &TraderId,
        event: &OrderFilled,
    ) -> anyhow::Result<()> {
        let position_id = Self::event_position_id(event)?;

        sqlx::query(
            r#"
            INSERT INTO "trader" (id)
            VALUES ($1)
            ON CONFLICT (id) DO NOTHING
        "#,
        )
        .bind(trader_id.as_str())
        .execute(&mut **transaction)
        .await
        .map(|_| ())
        .map_err(|e| anyhow::anyhow!("Failed to insert into trader table: {e}"))?;

        let query = insert_position_event_query(*trader_id);
        sqlx::query(query.statement)
            .bind(event.event_id.to_string())
            .bind("OrderFilled")
            .bind(event.trader_id.to_string())
            .bind(event.strategy_id.to_string())
            .bind(event.instrument_id.to_string())
            .bind(event.client_order_id.to_string())
            .bind(event.venue_order_id.to_string())
            .bind(event.account_id.to_string())
            .bind(event.trade_id.to_string())
            .bind(event.currency.code.as_str())
            .bind(event.order_type.to_string())
            .bind(event.order_side.to_string())
            .bind(event.last_px.to_string())
            .bind(event.last_qty.to_string())
            .bind(event.liquidity_side.to_string())
            .bind(position_id.to_string())
            .bind(event.commission.map(|commission| commission.to_string()))
            .bind(event.ts_event.to_string())
            .bind(event.ts_init.to_string())
            .execute(&mut **transaction)
            .await
            .map(|_| ())
            .map_err(|e| anyhow::anyhow!("Failed to insert into position_event table: {e}"))
    }

    fn event_position_id(event: &OrderFilled) -> anyhow::Result<PositionId> {
        event.position_id.ok_or_else(|| {
            anyhow::anyhow!(
                "Cannot persist position event with no position_id: {}",
                event.event_id
            )
        })
    }

    /// Inserts or updates an `AccountState` event via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL INSERT or UPDATE operation fails.
    pub async fn add_account(
        pool: &PgPool,
        trader_id: &TraderId,
        updated: bool,
        account_event: AccountState,
    ) -> anyhow::Result<()> {
        if updated {
            let exists =
                Self::check_if_account_event_exists(pool, trader_id, account_event.account_id)
                    .await?;

            if !exists {
                anyhow::bail!(
                    "Account event does not exist for account: {}",
                    account_event.account_id
                );
            }
        }

        let mut transaction = pool.begin().await?;
        sqlx::query("INSERT INTO public.trader (id) VALUES ($1) ON CONFLICT (id) DO NOTHING")
            .bind(trader_id.as_str())
            .execute(&mut *transaction)
            .await?;
        let balances = serde_json::to_value::<Vec<AccountBalance>>(account_event.balances)
            .map_err(|e| anyhow::anyhow!("Failed to serialize account balances: {e}"))?;
        let margins = serde_json::to_value::<Vec<MarginBalance>>(account_event.margins)
            .map_err(|e| anyhow::anyhow!("Failed to serialize margin balances: {e}"))?;

        let query = add_account_metadata_query(*trader_id);
        sqlx::query(query.statement)
            .bind(query.trader_id.as_str())
            .bind(account_event.account_id.to_string())
            .execute(&mut *transaction)
            .await
            .map(|_| ())
            .map_err(|e| anyhow::anyhow!("Failed to insert into account table: {e}"))?;

        let query = add_account_query(*trader_id);
        sqlx::query(query.statement)
            .bind(query.trader_id.as_str())
            .bind(account_event.event_id.to_string())
            .bind(account_event.account_type.to_string())
            .bind(account_event.account_id.to_string())
            .bind(account_event.base_currency.map(|x| x.code.as_str()))
            .bind(balances)
            .bind(margins)
            .bind(account_event.is_reported)
            .bind(account_event.ts_event.to_string())
            .bind(account_event.ts_init.to_string())
            .execute(&mut *transaction)
            .await
            .map(|_| ())
            .map_err(|e| anyhow::anyhow!("Failed to insert into account_event table: {e}"))?;
        transaction
            .commit()
            .await
            .map_err(|e| anyhow::anyhow!("Failed to commit add_account transaction: {e}"))
    }

    /// Loads all account events for `account_id` via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL SELECT or deserialization fails.
    pub async fn load_account_events(
        pool: &PgPool,
        trader_id: &TraderId,
        account_id: &AccountId,
    ) -> anyhow::Result<Vec<AccountState>> {
        let query = load_account_events_query(*trader_id);
        sqlx::query_as::<_, AccountEventModel>(query.statement)
            .bind(query.trader_id.as_str())
            .bind(account_id.to_string())
            .fetch_all(pool)
            .await
            .map(|rows| rows.into_iter().map(|row| row.0).collect())
            .map_err(|e| anyhow::anyhow!("Failed to load account events: {e}"))
    }

    /// Loads and assembles a complete `AccountAny` for `account_id` via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if assembling events or SQL operations fail.
    ///
    pub async fn load_account(
        pool: &PgPool,
        trader_id: &TraderId,
        account_id: &AccountId,
    ) -> anyhow::Result<Option<AccountAny>> {
        let account_events = Self::load_account_events(pool, trader_id, account_id).await;
        match account_events {
            Ok(account_events) => {
                if account_events.is_empty() {
                    return Ok(None);
                }
                let account = AccountAny::from_events(&account_events).map_err(|e| {
                    anyhow::anyhow!("Failed to assemble account {account_id} from events: {e}")
                })?;
                Ok(Some(account))
            }
            Err(e) => anyhow::bail!("Failed to load account events: {e}"),
        }
    }

    /// Loads and assembles all `AccountAny` entries via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if loading events or SQL operations fail.
    ///
    pub async fn load_accounts(
        pool: &PgPool,
        trader_id: &TraderId,
    ) -> anyhow::Result<Vec<AccountAny>> {
        let mut accounts: Vec<AccountAny> = Vec::new();
        let query = load_accounts_query(*trader_id);
        let account_ids: Vec<AccountId> = sqlx::query(query.statement)
            .bind(query.trader_id.as_str())
            .fetch_all(pool)
            .await
            .map(|rows| {
                rows.into_iter()
                    .map(|row| AccountId::from(row.get::<&str, _>(0)))
                    .collect()
            })
            .map_err(|e| anyhow::anyhow!("Failed to load account ids: {e}"))?;
        for id in account_ids {
            let account = Self::load_account(pool, trader_id, &id).await?;
            if let Some(account) = account {
                accounts.push(account);
            }
        }
        Ok(accounts)
    }

    /// Inserts a `TradeTick` entry via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL INSERT operation fails.
    pub async fn add_trade(
        pool: &PgPool,
        trader_id: &TraderId,
        trade: &TradeTick,
    ) -> anyhow::Result<()> {
        let mut transaction = pool.begin().await?;
        sqlx::query("INSERT INTO public.trader (id) VALUES ($1) ON CONFLICT (id) DO NOTHING")
            .bind(trader_id.as_str())
            .execute(&mut *transaction)
            .await?;

        let query = add_trade_query(*trader_id);
        sqlx::query(query.statement)
            .bind(query.trader_id.as_str())
            .bind(trade.instrument_id.to_string())
            .bind(trade.price.to_string())
            .bind(trade.size.to_string())
            .bind(AggressorSideModel(trade.aggressor_side))
            .bind(trade.trade_id.to_string())
            .bind(trade.ts_event.to_string())
            .bind(trade.ts_init.to_string())
            .execute(&mut *transaction)
            .await
            .map(|_| ())
            .map_err(|e| anyhow::anyhow!("Failed to insert into trade table: {e}"))?;
        transaction.commit().await?;
        Ok(())
    }

    /// Loads all `TradeTick` entries for `instrument_id` via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL SELECT or deserialization fails.
    pub async fn load_trades(
        pool: &PgPool,
        trader_id: &TraderId,
        instrument_id: &InstrumentId,
    ) -> anyhow::Result<Vec<TradeTick>> {
        let query = load_trades_query(*trader_id);
        sqlx::query_as::<_, TradeTickModel>(query.statement)
            .bind(query.trader_id.as_str())
            .bind(instrument_id.to_string())
            .fetch_all(pool)
            .await
            .map(|rows| rows.into_iter().map(|row| row.0).collect())
            .map_err(|e| anyhow::anyhow!("Failed to load trades: {e}"))
    }

    /// Inserts a `QuoteTick` entry via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL INSERT operation fails.
    pub async fn add_quote(
        pool: &PgPool,
        trader_id: &TraderId,
        quote: &QuoteTick,
    ) -> anyhow::Result<()> {
        let mut transaction = pool.begin().await?;
        sqlx::query("INSERT INTO public.trader (id) VALUES ($1) ON CONFLICT (id) DO NOTHING")
            .bind(trader_id.as_str())
            .execute(&mut *transaction)
            .await?;

        let query = add_quote_query(*trader_id);
        sqlx::query(query.statement)
            .bind(query.trader_id.as_str())
            .bind(quote.instrument_id.to_string())
            .bind(quote.bid_price.to_string())
            .bind(quote.ask_price.to_string())
            .bind(quote.bid_size.to_string())
            .bind(quote.ask_size.to_string())
            .bind(quote.ts_event.to_string())
            .bind(quote.ts_init.to_string())
            .execute(&mut *transaction)
            .await
            .map(|_| ())
            .map_err(|e| anyhow::anyhow!("Failed to insert into quote table: {e}"))?;
        transaction.commit().await?;
        Ok(())
    }

    /// Loads all `QuoteTick` entries for `instrument_id` via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL SELECT or deserialization fails.
    pub async fn load_quotes(
        pool: &PgPool,
        trader_id: &TraderId,
        instrument_id: &InstrumentId,
    ) -> anyhow::Result<Vec<QuoteTick>> {
        let query = load_quotes_query(*trader_id);
        sqlx::query_as::<_, QuoteTickModel>(query.statement)
            .bind(query.trader_id.as_str())
            .bind(instrument_id.to_string())
            .fetch_all(pool)
            .await
            .map(|rows| rows.into_iter().map(|row| row.0).collect())
            .map_err(|e| anyhow::anyhow!("Failed to load quotes: {e}"))
    }

    /// Inserts a `Bar` entry via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL INSERT operation fails.
    pub async fn add_bar(pool: &PgPool, trader_id: &TraderId, bar: &Bar) -> anyhow::Result<()> {
        if bar.bar_type.is_composite() {
            anyhow::bail!(
                "Cannot persist bar with composite bar type {}: the bar table stores only \
                 the standard form; standardize the bar type before persisting",
                bar.bar_type,
            );
        }

        let bar_step = i32::try_from(bar.bar_type.spec().step.get())
            .map_err(|e| anyhow::anyhow!("invalid bar step: {e}"))?;

        let mut transaction = pool.begin().await?;
        sqlx::query("INSERT INTO public.trader (id) VALUES ($1) ON CONFLICT (id) DO NOTHING")
            .bind(trader_id.as_str())
            .execute(&mut *transaction)
            .await?;

        let query = add_bar_query(*trader_id);
        sqlx::query(query.statement)
            .bind(query.trader_id.as_str())
            .bind(bar.bar_type.instrument_id().to_string())
            .bind(bar_step)
            .bind(BarAggregationModel(bar.bar_type.spec().aggregation))
            .bind(PriceTypeModel(bar.bar_type.spec().price_type))
            .bind(AggregationSourceModel(bar.bar_type.aggregation_source()))
            .bind(bar.open.to_string())
            .bind(bar.high.to_string())
            .bind(bar.low.to_string())
            .bind(bar.close.to_string())
            .bind(bar.volume.to_string())
            .bind(bar.ts_event.to_string())
            .bind(bar.ts_init.to_string())
            .execute(&mut *transaction)
            .await
            .map(|_| ())
            .map_err(|e| anyhow::anyhow!("Failed to insert into bar table: {e}"))?;
        transaction.commit().await?;
        Ok(())
    }

    /// Loads all `Bar` entries for `instrument_id` via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL SELECT or deserialization fails.
    pub async fn load_bars(
        pool: &PgPool,
        trader_id: &TraderId,
        instrument_id: &InstrumentId,
    ) -> anyhow::Result<Vec<Bar>> {
        let query = load_bars_query(*trader_id);
        sqlx::query_as::<_, BarModel>(query.statement)
            .bind(query.trader_id.as_str())
            .bind(instrument_id.to_string())
            .fetch_all(pool)
            .await
            .map(|rows| rows.into_iter().map(|row| row.0).collect())
            .map_err(|e| anyhow::anyhow!("Failed to load bars: {e}"))
    }

    /// Loads all distinct client order IDs from order events via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL SELECT or iteration fails.
    pub async fn load_distinct_order_event_client_ids(
        pool: &PgPool,
        trader_id: &TraderId,
    ) -> anyhow::Result<AHashMap<ClientOrderId, ClientId>> {
        let mut map: AHashMap<ClientOrderId, ClientId> = AHashMap::new();
        let query = load_distinct_order_event_client_ids_query(*trader_id);
        let result = sqlx::query_as::<_, OrderEventOrderClientIdCombination>(query.statement)
            .bind(query.trader_id.as_str())
            .fetch_all(pool)
            .await
            .map_err(|e| anyhow::anyhow!("Failed to load account ids: {e}"))?;

        for id in result {
            map.insert(id.client_order_id, id.client_id);
        }
        Ok(map)
    }

    /// Inserts or updates an order ID to position ID index entry via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL INSERT or UPDATE operation fails.
    pub async fn index_order_position(
        pool: &PgPool,
        trader_id: &TraderId,
        client_order_id: ClientOrderId,
        position_id: PositionId,
    ) -> anyhow::Result<()> {
        let mut transaction = pool.begin().await?;
        sqlx::query("INSERT INTO public.trader (id) VALUES ($1) ON CONFLICT (id) DO NOTHING")
            .bind(trader_id.as_str())
            .execute(&mut *transaction)
            .await?;

        let query = index_order_position_query(*trader_id);
        sqlx::query(query.statement)
            .bind(query.trader_id.as_str())
            .bind(client_order_id.to_string())
            .bind(position_id.to_string())
            .execute(&mut *transaction)
            .await
            .map(|_| ())
            .map_err(|e| {
                anyhow::anyhow!("Failed to insert into order_position_index table: {e}")
            })?;
        transaction.commit().await?;
        Ok(())
    }

    /// Loads the order ID to position ID index via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL SELECT or iteration fails.
    pub async fn load_index_order_position(
        pool: &PgPool,
        trader_id: &TraderId,
    ) -> anyhow::Result<AHashMap<ClientOrderId, PositionId>> {
        let mut map: AHashMap<ClientOrderId, PositionId> = AHashMap::new();
        let query = load_index_order_position_query(*trader_id);
        let result = sqlx::query_as::<_, OrderPositionIndexRow>(query.statement)
            .bind(query.trader_id.as_str())
            .fetch_all(pool)
            .await
            .map_err(|e| anyhow::anyhow!("Failed to load order position index: {e}"))?;

        for row in result {
            map.insert(row.client_order_id, row.position_id);
        }
        Ok(map)
    }

    /// Inserts a `Signal` entry via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL INSERT operation fails.
    pub async fn add_signal(
        pool: &PgPool,
        trader_id: &TraderId,
        signal: &Signal,
    ) -> anyhow::Result<()> {
        let mut transaction = pool.begin().await?;
        sqlx::query("INSERT INTO public.trader (id) VALUES ($1) ON CONFLICT (id) DO NOTHING")
            .bind(trader_id.as_str())
            .execute(&mut *transaction)
            .await?;

        let query = add_signal_query(*trader_id);
        sqlx::query(query.statement)
            .bind(query.trader_id.as_str())
            .bind(signal.name.to_string())
            .bind(signal.value.clone())
            .bind(signal.ts_event.to_string())
            .bind(signal.ts_init.to_string())
            .execute(&mut *transaction)
            .await
            .map(|_| ())
            .map_err(|e| anyhow::anyhow!("Failed to insert into signal table: {e}"))?;
        transaction.commit().await?;
        Ok(())
    }

    /// Loads all `Signal` entries by `name` via the provided `pool`.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL SELECT or deserialization fails.
    pub async fn load_signals(
        pool: &PgPool,
        trader_id: &TraderId,
        name: &str,
    ) -> anyhow::Result<Vec<Signal>> {
        let query = load_signals_query(*trader_id);
        sqlx::query_as::<_, SignalModel>(query.statement)
            .bind(query.trader_id.as_str())
            .bind(name)
            .fetch_all(pool)
            .await
            .map(|rows| rows.into_iter().map(|row| row.0).collect())
            .map_err(|e| anyhow::anyhow!("Failed to load signals: {e}"))
    }

    /// Inserts a `CustomData` entry via the provided `pool`.
    ///
    /// Serializes the model `CustomData` to full JSON and stores it in the JSONB `value` column.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL INSERT operation fails.
    pub async fn add_custom_data(
        pool: &PgPool,
        trader_id: &TraderId,
        data: &CustomData,
    ) -> anyhow::Result<()> {
        let json_bytes = serde_json::to_vec(data)
            .map_err(|e| anyhow::anyhow!("CustomData must be valid JSON: {e}"))?;
        let value_json: serde_json::Value = serde_json::from_slice(&json_bytes)
            .map_err(|e| anyhow::anyhow!("CustomData value must be valid JSON: {e}"))?;
        let data_type_obj = value_json
            .get("data_type")
            .and_then(|v| v.as_object())
            .ok_or_else(|| anyhow::anyhow!("CustomData JSON missing data_type"))?;
        let data_type_name = data_type_obj
            .get("type_name")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let metadata_json = data_type_obj
            .get("metadata")
            .cloned()
            .unwrap_or_else(|| serde_json::Value::Object(serde_json::Map::new()));
        let identifier = data_type_obj
            .get("identifier")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let mut transaction = pool.begin().await?;
        sqlx::query("INSERT INTO public.trader (id) VALUES ($1) ON CONFLICT (id) DO NOTHING")
            .bind(trader_id.as_str())
            .execute(&mut *transaction)
            .await?;

        let query = add_custom_data_query(*trader_id);
        sqlx::query(query.statement)
            .bind(query.trader_id.as_str())
            .bind(data_type_name)
            .bind(&metadata_json)
            .bind(identifier)
            .bind(&value_json)
            .bind(
                value_json
                    .get("ts_event")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or_else(|| data.ts_init().as_u64())
                    .to_string(),
            )
            .bind(data.ts_init().to_string())
            .execute(&mut *transaction)
            .await
            .map(|_| ())
            .map_err(|e| anyhow::anyhow!("Failed to insert into custom table: {e}"))?;
        transaction.commit().await?;
        Ok(())
    }

    /// Loads all `CustomData` entries of `data_type` via the provided `pool`.
    ///
    /// Filters by `data_type`, `metadata`, and `identifier` columns to match the requested data type.
    ///
    /// # Errors
    ///
    /// Returns an error if the SQL SELECT or deserialization fails.
    pub async fn load_custom_data(
        pool: &PgPool,
        trader_id: &TraderId,
        data_type: &DataType,
    ) -> anyhow::Result<Vec<CustomData>> {
        let metadata_json = data_type.metadata().as_ref().map_or(
            Ok(serde_json::Value::Object(serde_json::Map::new())),
            serde_json::to_value,
        )?;

        let type_name = data_type.type_name();
        let short_type = type_name.rsplit([':', '.']).next().unwrap_or(type_name);

        let rows = if let Some(identifier) = data_type.identifier() {
            let query = load_custom_data_query(*trader_id);
            sqlx::query(query.statement)
                .bind(query.trader_id.as_str())
                .bind(type_name)
                .bind(short_type)
                .bind(&metadata_json)
                .bind(identifier)
                .fetch_all(pool)
                .await
        } else {
            let query = load_custom_data_without_identifier_query(*trader_id);
            sqlx::query(query.statement)
                .bind(query.trader_id.as_str())
                .bind(type_name)
                .bind(short_type)
                .bind(&metadata_json)
                .fetch_all(pool)
                .await
        }
        .map_err(|e| anyhow::anyhow!("Failed to load custom data: {e}"))?;

        let mut results = Vec::with_capacity(rows.len());
        for row in rows {
            let value_json: serde_json::Value = row.try_get("value")?;
            let json_bytes = serde_json::to_vec(&value_json)
                .map_err(|e| anyhow::anyhow!("Failed to serialize JSON: {e}"))?;
            let custom =
                CustomData::from_json_bytes(&json_bytes).map_err(|e| anyhow::anyhow!("{e}"))?;
            results.push(custom);
        }
        Ok(results)
    }
}

#[cfg(test)]
mod general_tests {

    #[tokio::test]
    async fn test_global_keys_select_owners_without_values_and_filter_invalid_rows() {
        let connection = ConnectionDouble::default();
        let first = TraderId::from("FIRST-001");
        let second = TraderId::from("SECOND-002");
        add_general_on(&connection, &second, "positions:ledger", b"bad bytes")
            .await
            .unwrap();
        add_general_on(&connection, &first, "positions:ledger", b"")
            .await
            .unwrap();
        assert_eq!(
            all_general_keys_on(&connection, "positions:")
                .await
                .unwrap(),
            vec![
                (first, "positions:ledger".to_string()),
                (second, "positions:ledger".to_string())
            ]
        );

        let failing = ConnectionDouble {
            fail: true,
            ..Default::default()
        };
        assert_eq!(
            all_general_keys_on(&failing, "")
                .await
                .unwrap_err()
                .to_string(),
            "listing refused"
        );
    }

    #[tokio::test]
    async fn test_host_listing_drops_invalid_owners_beside_genuine_documents() {
        let connection = ConnectionDouble {
            additional_owner_keys: vec![
                ("invalid".to_string(), "positions:invalid".to_string()),
                (String::new(), "positions:empty-owner".to_string()),
            ],
            ..Default::default()
        };
        let first = TraderId::from("FIRST-001");
        let second = TraderId::from("SECOND-002");
        add_general_on(&connection, &first, "positions:first", b"")
            .await
            .unwrap();
        add_general_on(&connection, &second, "positions:second", b"bytes")
            .await
            .unwrap();
        assert_eq!(
            all_general_keys_on(&connection, "positions:")
                .await
                .unwrap(),
            vec![
                (first, "positions:first".to_string()),
                (second, "positions:second".to_string())
            ]
        );
    }

    use std::sync::Mutex;

    use super::*;

    #[derive(Default)]
    struct ConnectionDouble {
        rows: Mutex<AHashMap<(TraderId, String), Vec<u8>>>,
        fail: bool,
        additional_owner_keys: Vec<(String, String)>,
    }

    #[async_trait::async_trait]
    impl GeneralConnection for ConnectionDouble {
        async fn owner_keys(&self, statement: &str) -> anyhow::Result<Vec<(String, String)>> {
            assert_eq!(statement, "SELECT trader_id,id FROM public.general");

            if self.fail {
                anyhow::bail!("listing refused");
            }
            Ok(self
                .rows
                .lock()
                .unwrap()
                .keys()
                .map(|(owner, key)| (owner.to_string(), key.clone()))
                .chain(self.additional_owner_keys.iter().cloned())
                .collect())
        }

        async fn value(
            &self,
            statement: &str,
            trader_id: &TraderId,
            key: &str,
        ) -> anyhow::Result<Option<Vec<u8>>> {
            assert_eq!(
                statement,
                "SELECT value FROM public.general WHERE trader_id=$1 AND id=$2"
            );

            if self.fail {
                anyhow::bail!("read refused");
            }
            Ok(self
                .rows
                .lock()
                .unwrap()
                .get(&(*trader_id, key.to_string()))
                .cloned())
        }

        async fn delete(
            &self,
            statement: &str,
            trader_id: &TraderId,
            key: &str,
        ) -> anyhow::Result<u64> {
            assert_eq!(
                statement,
                "DELETE FROM public.general WHERE trader_id=$1 AND id=$2"
            );

            if self.fail {
                anyhow::bail!("delete refused");
            }
            Ok(u64::from(
                self.rows
                    .lock()
                    .unwrap()
                    .remove(&(*trader_id, key.to_string()))
                    .is_some(),
            ))
        }

        async fn key_names(
            &self,
            statement: &str,
            trader_id: &TraderId,
        ) -> anyhow::Result<Vec<String>> {
            assert_eq!(
                statement,
                "SELECT id FROM public.general WHERE trader_id=$1"
            );

            if self.fail {
                anyhow::bail!("listing refused");
            }
            Ok(self
                .rows
                .lock()
                .unwrap()
                .keys()
                .filter(|(owner, _)| owner == trader_id)
                .map(|(_, key)| key.clone())
                .collect())
        }

        async fn upsert(
            &self,
            statement: &str,
            trader_id: &TraderId,
            key: &str,
            value: &[u8],
        ) -> anyhow::Result<()> {
            assert_eq!(
                statement,
                "INSERT INTO public.general(trader_id,id,value) VALUES($1,$2,$3) ON CONFLICT(trader_id,id) DO UPDATE SET value=EXCLUDED.value"
            );

            if self.fail {
                anyhow::bail!("write refused");
            }
            self.rows
                .lock()
                .unwrap()
                .insert((*trader_id, key.to_string()), value.to_vec());
            Ok(())
        }

        async fn documents(
            &self,
            statement: &str,
            trader_id: &TraderId,
        ) -> anyhow::Result<Vec<GeneralRow>> {
            assert_eq!(
                statement,
                "SELECT trader_id,id,value FROM public.general WHERE trader_id=$1"
            );

            if self.fail {
                anyhow::bail!("read refused");
            }
            Ok(self
                .rows
                .lock()
                .unwrap()
                .iter()
                .filter(|((owner, _), _)| owner == trader_id)
                .map(|((owner, key), value)| GeneralRow {
                    trader_id: owner.to_string(),
                    id: key.clone(),
                    value: value.clone(),
                })
                .collect())
        }
    }

    #[tokio::test]
    async fn test_general_single_reads_deletes_and_literal_listing_bind_the_owner() {
        let connection = ConnectionDouble::default();
        let first = TraderId::from("FIRST-001");
        let second = TraderId::from("SECOND-002");

        for key in ["key_", "key%", "key[", "key?", "key*"] {
            add_general_on(&connection, &first, key, b"").await.unwrap();
        }
        add_general_on(&connection, &second, "key%", b"other")
            .await
            .unwrap();
        assert_eq!(
            load_one_general_on(&connection, &first, "key%")
                .await
                .unwrap(),
            Some(Vec::new())
        );
        assert_eq!(
            load_one_general_on(&connection, &first, "missing")
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            keys_general_on(&connection, &first, "key%").await.unwrap(),
            vec!["key%"]
        );
        assert_eq!(
            keys_general_on(&connection, &first, "key").await.unwrap(),
            vec!["key%", "key*", "key?", "key[", "key_"]
        );
        assert_eq!(
            delete_general_on(&connection, &first, "key%")
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            delete_general_on(&connection, &first, "key%")
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            load_one_general_on(&connection, &second, "key%")
                .await
                .unwrap(),
            Some(b"other".to_vec())
        );
    }

    #[tokio::test]
    async fn test_general_single_query_failures_never_become_absence_or_zero() {
        let connection = ConnectionDouble {
            fail: true,
            ..Default::default()
        };
        let owner = TraderId::from("TESTER-000");
        assert_eq!(
            load_one_general_on(&connection, &owner, "key")
                .await
                .unwrap_err()
                .to_string(),
            "read refused"
        );
        assert_eq!(
            delete_general_on(&connection, &owner, "key")
                .await
                .unwrap_err()
                .to_string(),
            "delete refused"
        );
        assert_eq!(
            keys_general_on(&connection, &owner, "")
                .await
                .unwrap_err()
                .to_string(),
            "listing refused"
        );
    }

    #[tokio::test]
    async fn scoped_general_queries_bind_owner_and_upsert_only_that_owner() {
        let connection = ConnectionDouble::default();
        let first = TraderId::from("FIRST-001");
        let second = TraderId::from("SECOND-002");
        add_general_on(&connection, &first, "", b"first")
            .await
            .unwrap();
        add_general_on(&connection, &second, "", b"second")
            .await
            .unwrap();
        add_general_on(&connection, &first, "", b"").await.unwrap();
        assert_eq!(
            load_general_on(&connection, &first).await.unwrap(),
            AHashMap::from([(String::new(), Vec::new())])
        );
        assert_eq!(
            load_general_on(&connection, &second).await.unwrap(),
            AHashMap::from([(String::new(), b"second".to_vec())])
        );
    }

    #[tokio::test]
    async fn general_query_failures_are_raised() {
        let owner = TraderId::from("TESTER-000");
        let connection = ConnectionDouble {
            fail: true,
            ..Default::default()
        };
        assert_eq!(
            add_general_on(&connection, &owner, "key", b"value")
                .await
                .unwrap_err()
                .to_string(),
            "write refused"
        );
        assert_eq!(
            load_general_on(&connection, &owner)
                .await
                .unwrap_err()
                .to_string(),
            "read refused"
        );
    }
}

#[cfg(test)]
mod trader_tests {
    use super::*;

    type QueryBuilder = fn(TraderId) -> CacheOwnedQuery;
    const READ_QUERIES: &[(&str, QueryBuilder)] = &[
        ("currency", load_currencies_query),
        ("currency", load_currency_query),
        ("instrument", load_instrument_query),
        ("instrument", load_instruments_query),
        ("order", load_order_snapshot_query),
        ("position", load_position_snapshot_query),
        ("order_event", check_if_order_initialized_exists_query),
        ("account_event", check_if_account_event_exists_query),
        ("order_event", load_order_events_query),
        ("order_event", load_orders_query),
        ("position_event", load_position_events_query),
        ("position_event", load_positions_query),
        ("account_event", load_account_events_query),
        ("account_event", load_accounts_query),
        ("trade", load_trades_query),
        ("quote", load_quotes_query),
        ("bar", load_bars_query),
        ("order_event", load_distinct_order_event_client_ids_query),
        ("order_position_index", load_index_order_position_query),
        ("signal", load_signals_query),
        ("custom", load_custom_data_query),
        ("custom", load_custom_data_without_identifier_query),
    ];
    const WRITE_QUERIES: &[(&str, QueryBuilder)] = &[
        ("currency", add_currency_query),
        ("instrument", add_instrument_query),
        ("order", add_order_snapshot_query),
        ("position", add_position_snapshot_query),
        ("client", add_order_event_client_query),
        ("order_event", add_order_event_query),
        ("position_event", insert_position_event_query),
        ("account", add_account_metadata_query),
        ("account_event", add_account_query),
        ("trade", add_trade_query),
        ("quote", add_quote_query),
        ("bar", add_bar_query),
        ("order_position_index", index_order_position_query),
        ("signal", add_signal_query),
        ("custom", add_custom_data_query),
    ];

    #[derive(Default)]
    struct OwnedConnectionDouble {
        rows: AHashMap<(String, TraderId, String), Vec<u8>>,
        commands: Vec<(String, TraderId)>,
    }

    impl OwnedConnectionDouble {
        fn read(&mut self, table: &str, query: CacheOwnedQuery, key: &str) -> Vec<Vec<u8>> {
            assert!(
                query.statement.contains(&format!("FROM \"{table}\""))
                    || query.statement.contains(&format!("FROM {table}"))
            );
            assert!(query.statement.contains("WHERE trader_id = $1"));
            self.commands
                .push((query.statement.to_string(), query.trader_id));
            self.rows
                .iter()
                .filter(|((stored_table, owner, stored_key), _)| {
                    stored_table == table && *owner == query.trader_id && stored_key == key
                })
                .map(|(_, value)| value.clone())
                .collect()
        }

        fn write(&mut self, table: &str, query: CacheOwnedQuery, key: &str, value: &[u8]) {
            assert!(
                query
                    .statement
                    .contains(&format!("INSERT INTO \"{table}\""))
                    || query.statement.contains(&format!("INSERT INTO {table}"))
            );
            assert!(query.statement.contains("trader_id"));
            if query.statement.contains("ON CONFLICT") {
                if table == "order_position_index" {
                    assert!(
                        query
                            .statement
                            .contains("ON CONFLICT (trader_id, client_order_id)")
                    );
                } else {
                    assert!(query.statement.contains("ON CONFLICT (trader_id, id)"));
                }
            }
            self.commands
                .push((query.statement.to_string(), query.trader_id));
            let address = (table.to_string(), query.trader_id, key.to_string());
            if query.statement.contains("DO NOTHING") {
                self.rows.entry(address).or_insert_with(|| value.to_vec());
            } else {
                self.rows.insert(address, value.to_vec());
            }
        }

        fn replace_position_history(&mut self, query: CacheOwnedQuery, key: &str) -> u64 {
            assert_eq!(
                query.statement,
                r#"DELETE FROM "position_event" WHERE trader_id = $1 AND position_id = $2"#
            );
            self.commands
                .push((query.statement.to_string(), query.trader_id));
            u64::from(
                self.rows
                    .remove(&(
                        "position_event".to_string(),
                        query.trader_id,
                        key.to_string(),
                    ))
                    .is_some(),
            )
        }
    }

    #[test]
    fn scoped_read_query_builders_bind_owner_for_every_existing_family() {
        let first = TraderId::from("A-001");
        let second = TraderId::from("B-001");
        for (table, build) in READ_QUERIES {
            let mut connection = OwnedConnectionDouble::default();
            connection.rows.insert(
                ((*table).to_string(), first, "same-id".to_string()),
                b"first".to_vec(),
            );
            connection.rows.insert(
                ((*table).to_string(), second, "same-id".to_string()),
                b"second".to_vec(),
            );
            assert_eq!(
                connection.read(table, build(first), "same-id"),
                vec![b"first".to_vec()]
            );
            assert_eq!(
                connection.read(table, build(second), "same-id"),
                vec![b"second".to_vec()]
            );
            assert_eq!(connection.commands[0].1, first);
            assert_eq!(connection.commands[1].1, second);
            assert_eq!(connection.rows.len(), 2);
        }
    }

    #[test]
    fn scoped_write_query_builders_keep_equal_local_ids_independent() {
        let first = TraderId::from("A-001");
        let second = TraderId::from("B-001");
        for (table, build) in WRITE_QUERIES {
            let mut connection = OwnedConnectionDouble::default();
            connection.write(table, build(second), "same-id", b"second");
            connection.write(table, build(first), "same-id", b"first");
            assert_eq!(
                connection.rows[&((*table).to_string(), second, "same-id".to_string())],
                b"second"
            );
            assert_eq!(
                connection.rows[&((*table).to_string(), first, "same-id".to_string())],
                b"first"
            );
            assert_eq!(connection.rows.len(), 2);
            assert_eq!(connection.commands[0].1, second);
            assert_eq!(connection.commands[1].1, first);
        }
    }

    #[test]
    fn scoped_position_replacement_and_replay_queries_keep_the_same_owner() {
        let first = TraderId::from("A-001");
        let second = TraderId::from("B-001");
        let mut connection = OwnedConnectionDouble::default();
        for table in ["position", "position_event", "instrument"] {
            connection.rows.insert(
                (table.to_string(), first, "same-id".to_string()),
                b"first".to_vec(),
            );
            connection.rows.insert(
                (table.to_string(), second, "same-id".to_string()),
                b"second".to_vec(),
            );
        }
        assert_eq!(
            connection.read("position", load_position_snapshot_query(first), "same-id"),
            vec![b"first".to_vec()]
        );
        assert_eq!(
            connection.read(
                "position_event",
                load_position_events_query(first),
                "same-id"
            ),
            vec![b"first".to_vec()]
        );
        assert_eq!(
            connection.read("instrument", load_instrument_query(first), "same-id"),
            vec![b"first".to_vec()]
        );
        assert_eq!(
            connection.replace_position_history(add_position_query(first), "same-id"),
            1
        );
        assert_eq!(
            connection.read(
                "position_event",
                load_position_events_query(first),
                "same-id"
            ),
            Vec::<Vec<u8>>::new()
        );
        assert_eq!(
            connection.read(
                "position_event",
                load_position_events_query(second),
                "same-id"
            ),
            vec![b"second".to_vec()]
        );
    }
    const TABLES: &[&str] = &[
        "general",
        "order_position_index",
        "order_event",
        "position_event",
        "order",
        "position",
        "account_event",
        "trade",
        "quote",
        "bar",
        "signal",
        "custom",
        "strategy",
        "client",
        "account",
        "instrument",
        "currency",
        "trader",
    ];
    type StoredRows = AHashMap<(String, String, String), Vec<u8>>;
    type TraderCommands = std::sync::Arc<std::sync::Mutex<Vec<(String, Option<TraderId>)>>>;
    #[derive(Default)]
    struct TraderConnectionDouble {
        rows: StoredRows,
        before: Option<StoredRows>,
        commands: TraderCommands,
        fail_at: Option<usize>,
        rollback_error: bool,
        uncertain_commit: bool,
        pending_delete: bool,
        count_override: Option<u64>,
        discarded: std::sync::Arc<std::sync::atomic::AtomicBool>,
    }
    impl Drop for TraderConnectionDouble {
        fn drop(&mut self) {
            self.discarded
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
    impl TraderConnectionDouble {
        fn record(&self, statement: &str, owner: Option<TraderId>) -> anyhow::Result<()> {
            let mut commands = self.commands.lock().unwrap();
            let index = commands.len();
            commands.push((statement.to_string(), owner));
            anyhow::ensure!(
                self.fail_at != Some(index),
                "injected failure {index}: {statement}"
            );
            Ok(())
        }
        fn populated() -> Self {
            let mut con = Self::default();
            for table in TABLES {
                for owner in ["A-001", "B-001"] {
                    let key = if *table == "trader" { owner } else { "same-id" };
                    con.rows.insert(
                        ((*table).to_string(), owner.to_string(), key.to_string()),
                        b"\x00\xffmalformed".to_vec(),
                    );
                }
            }
            con.rows.insert(
                ("chain".into(), "A-001".into(), "same-id".into()),
                b"blockchain".to_vec(),
            );
            con
        }
    }
    #[async_trait::async_trait]
    impl TraderConnection for TraderConnectionDouble {
        async fn begin(&mut self) -> anyhow::Result<()> {
            self.record("BEGIN", None)?;
            self.before = Some(self.rows.clone());
            Ok(())
        }
        async fn delete_owned(&mut self, statement: &str, owner: &TraderId) -> anyhow::Result<u64> {
            self.record(statement, Some(*owner))?;
            if self.pending_delete {
                std::future::pending::<()>().await;
            }
            let table = statement
                .strip_prefix("DELETE FROM public.")
                .unwrap()
                .split_whitespace()
                .next()
                .unwrap()
                .trim_matches('"');
            let before = self.rows.len();
            self.rows.retain(|(stored_table, stored_owner, key), _| {
                stored_table != table
                    || if table == "trader" {
                        key != owner.as_str()
                    } else {
                        stored_owner != owner.as_str()
                    }
            });
            Ok(self
                .count_override
                .unwrap_or(u64::try_from(before - self.rows.len())?))
        }
        async fn commit(&mut self) -> anyhow::Result<()> {
            if self.uncertain_commit {
                self.before = None;
                anyhow::bail!("commit response lost");
            }
            self.record("COMMIT", None)?;
            self.before = None;
            Ok(())
        }
        async fn rollback(&mut self) -> anyhow::Result<()> {
            self.record("ROLLBACK", None)?;
            anyhow::ensure!(!self.rollback_error, "rollback refused");
            if let Some(before) = self.before.take() {
                self.rows = before;
            }
            Ok(())
        }
        async fn owner_ids(&mut self, statement: &str) -> anyhow::Result<Vec<String>> {
            self.record(statement, None)?;
            assert_eq!(statement.matches("SELECT ").count(), 18);
            assert_eq!(statement.matches(" UNION ALL ").count(), 17);
            let mut result = Vec::new();
            for table in TABLES {
                let expected = if *table == "trader" {
                    "SELECT id AS trader_id FROM public.trader".to_string()
                } else {
                    format!("SELECT trader_id FROM public.\"{table}\"")
                };
                assert!(statement.contains(&expected));
                result.extend(
                    self.rows
                        .keys()
                        .filter(|(stored_table, _, _)| stored_table == table)
                        .map(|(_, owner, key)| {
                            if *table == "trader" {
                                key.clone()
                            } else {
                                owner.clone()
                            }
                        }),
                );
            }
            Ok(result)
        }
    }
    #[tokio::test]
    async fn trader_flush_deletes_each_owned_table_in_order_and_keeps_other_bytes() {
        let mut con = TraderConnectionDouble::populated();
        let before = con.rows.clone();
        let owner = TraderId::from("A-001");
        assert_eq!(flush_trader_on(&mut con, &owner).await.unwrap(), 18);
        let commands = con.commands.lock().unwrap().clone();
        assert_eq!(commands.len(), 20);
        assert_eq!(commands[0], ("BEGIN".into(), None));
        for (table, command) in TABLES.iter().zip(&commands[1..19]) {
            let statement = if *table == "trader" {
                "DELETE FROM public.trader WHERE id=$1".to_string()
            } else {
                format!("DELETE FROM public.\"{table}\" WHERE trader_id=$1")
            };
            assert_eq!(*command, (statement, Some(owner)));
        }
        assert_eq!(commands[19], ("COMMIT".into(), None));
        for (key, bytes) in before {
            if key.1 == "B-001" || key.0 == "chain" {
                assert_eq!(con.rows.get(&key), Some(&bytes));
            }
        }
        assert_eq!(
            traders_on(&mut con).await.unwrap(),
            vec![TraderId::from("B-001")]
        );
        assert_eq!(flush_trader_on(&mut con, &owner).await.unwrap(), 0);
    }
    #[tokio::test]
    async fn trader_listing_includes_every_sole_collection_without_decoding_values() {
        for table in TABLES {
            let mut con = TraderConnectionDouble::default();
            let key = if *table == "trader" {
                "A-001"
            } else {
                "same-id"
            };
            con.rows.insert(
                ((*table).to_string(), "A-001".into(), key.into()),
                b"\xffinvalid-json".to_vec(),
            );
            assert_eq!(
                traders_on(&mut con).await.unwrap(),
                vec![TraderId::from("A-001")]
            );
            assert_eq!(
                flush_trader_on(&mut con, &TraderId::from("A-001"))
                    .await
                    .unwrap(),
                1
            );
            assert!(traders_on(&mut con).await.unwrap().is_empty());
        }
        let mut con = TraderConnectionDouble::default();
        con.rows.insert(
            ("general".into(), "invalid".into(), "id".into()),
            Vec::new(),
        );
        assert!(
            traders_on(&mut con)
                .await
                .unwrap_err()
                .to_string()
                .contains("invalid stored trader owner")
        );
        con.fail_at = Some(con.commands.lock().unwrap().len());
        assert!(traders_on(&mut con).await.is_err());
    }
    #[tokio::test]
    async fn trader_flush_rolls_back_each_statement_failure_and_preserves_the_cause() {
        for fail_at in 0..20 {
            let mut con = TraderConnectionDouble::populated();
            let before = con.rows.clone();
            con.fail_at = Some(fail_at);
            let error = flush_trader_on(&mut con, &TraderId::from("A-001"))
                .await
                .unwrap_err();
            assert!(format!("{error:#}").contains(&format!("injected failure {fail_at}")));
            assert_eq!(con.rows, before);
            let commands = con.commands.lock().unwrap();
            assert_eq!(
                commands.last().unwrap().0,
                if fail_at == 0 { "BEGIN" } else { "ROLLBACK" }
            );
        }
        let mut con = TraderConnectionDouble::populated();
        con.fail_at = Some(2);
        con.rollback_error = true;
        let error = flush_trader_on(&mut con, &TraderId::from("A-001"))
            .await
            .unwrap_err();
        let error = format!("{error:#}");
        assert!(error.contains("injected failure 2"));
        assert!(error.contains("rollback refused"));
    }
    #[tokio::test]
    async fn trader_flush_reports_count_overflow_and_commit_response_uncertainty() {
        let mut con = TraderConnectionDouble::populated();
        let before = con.rows.clone();
        con.count_override = Some(u64::MAX);
        assert!(
            flush_trader_on(&mut con, &TraderId::from("A-001"))
                .await
                .unwrap_err()
                .to_string()
                .contains("failed to flush")
        );
        assert_eq!(con.rows, before);
        let mut con = TraderConnectionDouble::populated();
        con.uncertain_commit = true;
        assert!(
            format!(
                "{:#}",
                flush_trader_on(&mut con, &TraderId::from("A-001"))
                    .await
                    .unwrap_err()
            )
            .contains("commit response lost")
        );
        assert!(
            !con.rows
                .keys()
                .any(|(table, owner, _)| table != "chain" && owner == "A-001")
        );
    }
    #[tokio::test]
    async fn trader_flush_timeout_discards_the_owned_connection_without_committing() {
        let mut con = TraderConnectionDouble::populated();
        con.pending_delete = true;
        let discarded = con.discarded.clone();
        let commands = con.commands.clone();
        let result = tokio::time::timeout(std::time::Duration::from_millis(1), async move {
            flush_trader_on(&mut con, &TraderId::from("A-001")).await
        })
        .await;
        assert!(result.is_err());
        assert!(discarded.load(std::sync::atomic::Ordering::SeqCst));
        assert!(
            !commands
                .lock()
                .unwrap()
                .iter()
                .any(|(statement, _)| statement == "COMMIT")
        );
        let mut next = TraderConnectionDouble::populated();
        assert_eq!(
            flush_trader_on(&mut next, &TraderId::from("A-001"))
                .await
                .unwrap(),
            18
        );
    }
}
