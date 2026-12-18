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

use bytes::Bytes;
use nautilus_common::{cache::CacheConfig, live::get_runtime};
use nautilus_core::{
    UUID4,
    python::{to_pyruntime_err, to_pyvalue_err},
};
use nautilus_model::{
    data::{CustomData, DataType},
    identifiers::{AccountId, ClientOrderId, PositionId, TraderId},
    python::{
        account::account_any_to_pyobject, instruments::instrument_any_to_pyobject,
        orders::order_any_to_pyobject,
    },
};
use pyo3::{
    IntoPyObjectExt,
    prelude::*,
    types::{PyBytes, PyDict},
};
use serde_json::Value;

use crate::redis::{
    cache::{RedisCacheConfig, RedisCacheDatabase},
    queries::DatabaseQueries,
};

#[pymethods]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
impl RedisCacheDatabase {
    /// Deletes the target trader's keys after this writer's preceding commands.
    ///
    /// # Errors
    ///
    /// Returns unsupported-profile, delivery or acknowledgement errors.
    #[pyo3(name = "flush_trader")]
    fn py_flush_trader(&self, py: Python<'_>, trader_id: TraderId) -> PyResult<u64> {
        py.detach(|| self.flush_trader(&trader_id).map_err(to_pyruntime_err))
    }

    /// Lists sorted unique owners stated by stored trader-prefixed keys.
    ///
    /// # Errors
    ///
    /// Returns unsupported-profile, scan or acknowledgement errors.
    #[pyo3(name = "traders")]
    fn py_traders(&self, py: Python<'_>) -> PyResult<Vec<TraderId>> {
        py.detach(|| self.traders().map_err(to_pyruntime_err))
    }

    #[getter]
    #[pyo3(name = "trader_id")]
    fn py_trader_id(&self) -> TraderId {
        self.trader_id
    }

    /// Lists stored trader/key pairs in the supported stable namespace.
    ///
    /// # Errors
    ///
    /// Returns namespace, scan or channel errors.
    #[pyo3(name = "keys_general_all", signature = (prefix=""))]
    fn py_keys_general_all(
        &self,
        py: Python<'_>,
        prefix: &str,
    ) -> PyResult<Vec<(TraderId, String)>> {
        py.detach(|| self.keys_general_all(prefix).map_err(to_pyruntime_err))
    }

    /// Reads an addressed general document without hydrating memory.
    ///
    /// # Errors
    ///
    /// Returns namespace, read or channel errors.
    #[pyo3(name = "load_general_for")]
    fn py_load_general_for(
        &self,
        py: Python<'_>,
        trader_id: TraderId,
        key: &str,
    ) -> PyResult<Option<Py<PyBytes>>> {
        py.detach(|| self.load_general_for(&trader_id, key))
            .map(|value| value.map(|value| PyBytes::new(py, &value).unbind()))
            .map_err(to_pyruntime_err)
    }

    /// Deletes an addressed general document through this connection's writer.
    ///
    /// # Errors
    ///
    /// Returns namespace or acknowledged delivery errors.
    #[pyo3(name = "delete_general_for")]
    fn py_delete_general_for(
        &self,
        py: Python<'_>,
        trader_id: TraderId,
        key: &str,
    ) -> PyResult<u64> {
        py.detach(|| {
            self.delete_general_for(&trader_id, key)
                .map_err(to_pyruntime_err)
        })
    }

    /// Creates a new `RedisCacheDatabase` instance for the given `trader_id`, `instance_id`, and `config`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The database configuration is missing in `config`.
    /// - Establishing the Redis connection fails.
    /// - The command processing task cannot be spawned.
    #[new]
    #[pyo3(signature = (trader_id, instance_id, config_json, database_config_json=None))]
    fn py_new(
        trader_id: TraderId,
        instance_id: UUID4,
        #[gen_stub(override_type(type_repr = "bytes"))] config_json: &[u8],
        #[gen_stub(override_type(type_repr = "bytes | None"))] database_config_json: Option<&[u8]>,
    ) -> PyResult<Self> {
        let (config, database) = parse_inputs(config_json, database_config_json)?;
        let result = get_runtime()
            .block_on(async { Self::new(trader_id, instance_id, config, database).await });
        result.map_err(to_pyruntime_err)
    }

    #[pyo3(name = "close")]
    fn py_close(&mut self) {
        self.close();
    }

    #[pyo3(name = "flushdb")]
    fn py_flushdb(&mut self) {
        get_runtime().block_on(async { self.flushdb().await });
    }

    /// Retrieves all keys matching the given `pattern` from Redis for this trader.
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying Redis scan operation fails.
    #[pyo3(name = "keys")]
    fn py_keys(&mut self, pattern: &str) -> PyResult<Vec<String>> {
        let result = get_runtime().block_on(async { self.keys(pattern).await });
        result.map_err(to_pyruntime_err)
    }

    /// Scans full database keys using an unprefixed pattern.
    ///
    /// # Errors
    ///
    /// Returns an error if the Redis scan fails.
    #[pyo3(name = "keys_all")]
    fn py_keys_all(&mut self, pattern: &str) -> PyResult<Vec<String>> {
        get_runtime()
            .block_on(self.keys_all(pattern))
            .map_err(to_pyruntime_err)
    }

    /// Loads local general documents, raising on non-string values.
    ///
    /// # Errors
    ///
    /// Returns scan, GET or channel errors without omitting failed documents.
    #[pyo3(name = "load_general_documents")]
    #[gen_stub(override_return_type(type_repr = "dict[str, bytes]"))]
    fn py_load_general_documents(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        let documents = py
            .detach(|| self.load_general_documents())
            .map_err(to_pyruntime_err)?;
        let result = PyDict::new(py);
        for (key, value) in documents {
            result.set_item(key, PyBytes::new(py, &value))?;
        }
        Ok(result.unbind())
    }

    /// Reads one local general key, preserving the difference between absent and empty.
    ///
    /// # Errors
    ///
    /// Returns an error if GET fails, including a non-string value.
    #[pyo3(name = "read_general")]
    fn py_read_general(&self, py: Python<'_>, key: &str) -> PyResult<Option<Py<PyBytes>>> {
        py.detach(|| self.load_general(key))
            .map(|value| value.map(|value| PyBytes::new(py, &value).unbind()))
            .map_err(to_pyruntime_err)
    }

    /// Deletes one local general key in writer order, returning the acknowledged DEL count.
    ///
    /// A retried DEL can acknowledge zero after an earlier unanswered DEL removed the key.
    ///
    /// # Errors
    ///
    /// Returns an error if delivery fails terminally or either command channel is closed.
    #[pyo3(name = "delete_general")]
    fn py_delete_general(&self, py: Python<'_>, key: &str) -> PyResult<u64> {
        py.detach(|| self.delete_general(key).map_err(to_pyruntime_err))
    }

    /// Lists sorted unique local general keys using a literal prefix.
    ///
    /// # Errors
    ///
    /// Returns Redis scan and channel errors.
    #[pyo3(name = "keys_general", signature = (prefix=""))]
    fn py_keys_general(&self, py: Python<'_>, prefix: &str) -> PyResult<Vec<String>> {
        py.detach(|| self.keys_general(prefix).map_err(to_pyruntime_err))
    }

    #[pyo3(name = "load_all")]
    fn py_load_all(&mut self) -> PyResult<Py<PyAny>> {
        let result = get_runtime().block_on(async {
            DatabaseQueries::load_all(&self.con, self.get_encoding(), self.get_trader_key()).await
        });

        match result {
            Ok(cache_map) => Python::attach(|py| {
                let dict = PyDict::new(py);

                // Load currencies
                let currencies_dict = PyDict::new(py);
                for (key, value) in cache_map.currencies {
                    currencies_dict
                        .set_item(key.to_string(), value)
                        .map_err(to_pyvalue_err)?;
                }
                dict.set_item("currencies", currencies_dict)
                    .map_err(to_pyvalue_err)?;

                // Load instruments
                let instruments_dict = PyDict::new(py);
                for (key, value) in cache_map.instruments {
                    let py_object = instrument_any_to_pyobject(py, value)?;
                    instruments_dict
                        .set_item(key, py_object)
                        .map_err(to_pyvalue_err)?;
                }
                dict.set_item("instruments", instruments_dict)
                    .map_err(to_pyvalue_err)?;

                // Load synthetics
                let synthetics_dict = PyDict::new(py);
                for (key, value) in cache_map.synthetics {
                    synthetics_dict
                        .set_item(key, value)
                        .map_err(to_pyvalue_err)?;
                }
                dict.set_item("synthetics", synthetics_dict)
                    .map_err(to_pyvalue_err)?;

                // Load accounts
                let accounts_dict = PyDict::new(py);
                for (key, value) in cache_map.accounts {
                    let py_object = account_any_to_pyobject(py, value)?;
                    accounts_dict
                        .set_item(key, py_object)
                        .map_err(to_pyvalue_err)?;
                }
                dict.set_item("accounts", accounts_dict)
                    .map_err(to_pyvalue_err)?;

                // Load orders
                let orders_dict = PyDict::new(py);
                for (key, value) in cache_map.orders {
                    let py_object = order_any_to_pyobject(py, value)?;
                    orders_dict
                        .set_item(key, py_object)
                        .map_err(to_pyvalue_err)?;
                }
                dict.set_item("orders", orders_dict)
                    .map_err(to_pyvalue_err)?;

                // Load positions
                let positions_dict = PyDict::new(py);
                for (key, value) in cache_map.positions {
                    positions_dict
                        .set_item(key, value)
                        .map_err(to_pyvalue_err)?;
                }
                dict.set_item("positions", positions_dict)
                    .map_err(to_pyvalue_err)?;

                dict.into_py_any(py)
            }),
            Err(e) => Err(to_pyruntime_err(e)),
        }
    }

    /// Reads the value(s) associated with `key` for this trader from Redis.
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying Redis read operation fails.
    #[pyo3(name = "read")]
    fn py_read(&mut self, py: Python, key: &str) -> PyResult<Vec<Py<PyAny>>> {
        let result = get_runtime().block_on(async { self.read(key).await });
        match result {
            Ok(result) => {
                let vec_py_bytes = result
                    .into_iter()
                    .map(|r| PyBytes::new(py, r.as_ref()).into())
                    .collect::<Vec<Py<PyAny>>>();
                Ok(vec_py_bytes)
            }
            Err(e) => Err(to_pyruntime_err(e)),
        }
    }

    /// Reads multiple values using bulk operations for efficiency.
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying Redis read operation fails.
    #[pyo3(name = "read_bulk")]
    #[expect(clippy::needless_pass_by_value)]
    fn py_read_bulk(&mut self, py: Python, keys: Vec<String>) -> PyResult<Vec<Option<Py<PyAny>>>> {
        let result = get_runtime().block_on(async { self.read_bulk(&keys).await });
        match result {
            Ok(results) => {
                let vec_py_bytes = results
                    .into_iter()
                    .map(|opt| opt.map(|bytes| PyBytes::new(py, bytes.as_ref()).into()))
                    .collect::<Vec<Option<Py<PyAny>>>>();
                Ok(vec_py_bytes)
            }
            Err(e) => Err(to_pyruntime_err(e)),
        }
    }

    /// Sends an insert command for `key` with optional `payload` to Redis via the background task.
    ///
    /// # Errors
    ///
    /// Returns an error if the command cannot be sent to the background task channel.
    #[pyo3(name = "insert")]
    fn py_insert(&mut self, key: String, payload: Vec<Vec<u8>>) -> PyResult<()> {
        let payload: Vec<Bytes> = payload.into_iter().map(Bytes::from).collect();
        self.insert(key, Some(payload)).map_err(to_pyvalue_err)
    }

    /// Sends an update command for `key` with optional `payload` to Redis via the background task.
    ///
    /// # Errors
    ///
    /// Returns an error if the command cannot be sent to the background task channel.
    #[pyo3(name = "update")]
    fn py_update(&mut self, key: String, payload: Vec<Vec<u8>>) -> PyResult<()> {
        let payload: Vec<Bytes> = payload.into_iter().map(Bytes::from).collect();
        self.update(key, Some(payload)).map_err(to_pyvalue_err)
    }

    /// Sends a delete command for `key` with optional `payload` to Redis via the background task.
    ///
    /// # Errors
    ///
    /// Returns an error if the command cannot be sent to the background task channel.
    #[pyo3(name = "delete")]
    #[pyo3(signature = (key, payload=None))]
    fn py_delete(&mut self, key: String, payload: Option<Vec<Vec<u8>>>) -> PyResult<()> {
        let payload: Option<Vec<Bytes>> =
            payload.map(|vec| vec.into_iter().map(Bytes::from).collect());
        self.delete(key, payload).map_err(to_pyvalue_err)
    }

    /// Delete the given order from the database with full index cleanup.
    ///
    /// # Errors
    ///
    /// Returns an error if the command cannot be sent to the background task channel.
    #[pyo3(name = "delete_order")]
    fn py_delete_order(&mut self, client_order_id: &str) -> PyResult<()> {
        let client_order_id = ClientOrderId::new(client_order_id);
        self.delete_order(&client_order_id).map_err(to_pyvalue_err)
    }

    /// Delete the given position from the database with full index cleanup.
    ///
    /// # Errors
    ///
    /// Returns an error if the command cannot be sent to the background task channel.
    #[pyo3(name = "delete_position")]
    fn py_delete_position(&mut self, position_id: &str) -> PyResult<()> {
        let position_id = PositionId::new(position_id);
        self.delete_position(&position_id).map_err(to_pyvalue_err)
    }

    /// Delete the given account event from the database.
    ///
    /// # Errors
    ///
    /// Returns an error if the command cannot be sent to the background task channel.
    #[pyo3(name = "delete_account_event")]
    fn py_delete_account_event(&mut self, account_id: &str, event_id: &str) -> PyResult<()> {
        let account_id = AccountId::new(account_id);
        self.delete_account_event(&account_id, event_id)
            .map_err(to_pyvalue_err)
    }

    /// Stores custom data in Redis (key format: `custom:<ts_init_020>:<uuid>`, value: full JSON).
    ///
    /// # Errors
    ///
    /// Returns an error if serialization fails or the insert command cannot be sent.
    #[pyo3(name = "add_custom_data")]
    #[expect(clippy::needless_pass_by_value)]
    fn py_add_custom_data(&mut self, data: CustomData) -> PyResult<()> {
        self.add_custom_data(&data).map_err(to_pyvalue_err)
    }

    /// Loads custom data from Redis matching the given `data_type` (blocking).
    ///
    /// Spawns the async query on the global Nautilus runtime and blocks until
    /// the result arrives via a channel. Safe from any thread context (Python,
    /// test runtimes, plain threads).
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails or the reply channel is closed.
    #[pyo3(name = "load_custom_data")]
    #[expect(clippy::needless_pass_by_value)]
    fn py_load_custom_data(
        &mut self,
        py: Python<'_>,
        data_type: DataType,
    ) -> PyResult<Vec<CustomData>> {
        py.detach(|| self.load_custom_data(&data_type).map_err(to_pyvalue_err))
    }
}

fn parse_inputs(
    config_json: &[u8],
    database_config_json: Option<&[u8]>,
) -> PyResult<(CacheConfig, RedisCacheConfig)> {
    let mut config_value: Value = serde_json::from_slice(config_json).map_err(to_pyvalue_err)?;
    // TODO: Remove the legacy embedded database path once Python v2 callers use database_config_json.
    let legacy_database = config_value
        .as_object_mut()
        .and_then(|object| object.remove("database"));

    let config = serde_json::from_value(config_value).map_err(to_pyvalue_err)?;
    let database = match database_config_json {
        Some(raw) => serde_json::from_slice(raw).map_err(to_pyvalue_err)?,
        None => match legacy_database {
            Some(value) => config_from_legacy_database(value)?,
            None => RedisCacheConfig::default(),
        },
    };

    Ok((config, database))
}

fn config_from_legacy_database(mut value: Value) -> PyResult<RedisCacheConfig> {
    if value.is_null() {
        return Ok(RedisCacheConfig::default());
    }

    remove_legacy_selector(&mut value, "cache database")?;
    if let Some(object) = value.as_object_mut()
        && let Some(database) = object.remove("database")
        && !database.is_null()
    {
        return Err(to_pyvalue_err("Redis database names are not supported"));
    }
    serde_json::from_value(value).map_err(to_pyvalue_err)
}

fn remove_legacy_selector(value: &mut Value, label: &str) -> PyResult<()> {
    let Some(object) = value.as_object_mut() else {
        return Ok(());
    };

    let selector = object
        .remove("database_type")
        .or_else(|| object.remove("type"));
    let Some(selector) = selector else {
        return Ok(());
    };
    let Some(selector) = selector.as_str() else {
        return Err(to_pyvalue_err(format!(
            "invalid {label} type selector, expected string"
        )));
    };

    if selector != "redis" {
        return Err(to_pyvalue_err(format!(
            "invalid {label} type selector, expected 'redis', was '{selector}'"
        )));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use serde_json::json;

    use super::*;

    #[rstest]
    fn test_legacy_database_name_accepts_only_null() {
        assert!(config_from_legacy_database(json!({"type":"redis","database":null})).is_ok());
        assert!(config_from_legacy_database(json!({"type":"redis","database":"other"})).is_err());
    }

    #[rstest]
    fn test_default_cache_config_accepts_serialized_database_name() {
        let default = serde_json::to_value(CacheConfig::default()).unwrap();
        let mut input = default.clone();
        input["database"] = json!({"type": "redis", "database": null});
        let (config, database) = parse_inputs(&serde_json::to_vec(&input).unwrap(), None).unwrap();
        assert_eq!(serde_json::to_value(config).unwrap(), default);
        assert_eq!(database, RedisCacheConfig::default());
    }

    #[rstest]
    fn test_parse_inputs_accepts_legacy_database() {
        let config_json = serde_json::to_vec(&json!({
            "database": {
                "type": "redis",
                "host": "redis.example.com",
                "port": 6380,
                "password": "secret",
                "ssl": true,
            },
            "encoding": "json",
            "buffer_interval_ms": 25,
        }))
        .unwrap();

        let (config, database) = parse_inputs(&config_json, None).unwrap();

        assert_eq!(config.buffer_interval_ms, Some(25));
        assert_eq!(database.host, Some("redis.example.com".to_string()));
        assert_eq!(database.port, Some(6380));
        assert_eq!(database.password, Some("secret".to_string()));
        assert!(database.ssl);
    }

    #[rstest]
    fn test_parse_inputs_defaults_null_legacy_database() {
        let config_json = serde_json::to_vec(&json!({
            "database": null,
            "buffer_interval_ms": 50,
        }))
        .unwrap();

        let (config, database) = parse_inputs(&config_json, None).unwrap();

        assert_eq!(config.buffer_interval_ms, Some(50));
        assert_eq!(database, RedisCacheConfig::default());
    }

    #[rstest]
    fn test_parse_inputs_prefers_explicit_database_config() {
        let config_json = serde_json::to_vec(&json!({
            "database": {
                "type": "redis",
                "host": "legacy.example.com",
            },
        }))
        .unwrap();
        let database_config_json = serde_json::to_vec(&json!({
            "host": "explicit.example.com",
            "port": 6381,
        }))
        .unwrap();

        let (_, database) = parse_inputs(&config_json, Some(&database_config_json)).unwrap();

        assert_eq!(database.host, Some("explicit.example.com".to_string()));
        assert_eq!(database.port, Some(6381));
    }

    #[rstest]
    fn test_parse_inputs_rejects_non_redis_legacy_database() {
        Python::initialize();
        let config_json = serde_json::to_vec(&json!({
            "database": {
                "type": "postgres",
            },
        }))
        .unwrap();

        let error = parse_inputs(&config_json, None).unwrap_err();

        assert_eq!(
            error.to_string(),
            "ValueError: invalid cache database type selector, expected 'redis', was 'postgres'"
        );
    }
}
