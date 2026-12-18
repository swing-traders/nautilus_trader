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
use nautilus_common::{cache::database::CacheDatabaseAdapter, live::get_runtime, signal::Signal};
use nautilus_core::python::to_pyruntime_err;
use nautilus_model::{
    data::{Bar, CustomData, DataType, QuoteTick, TradeTick},
    events::{OrderSnapshot, PositionSnapshot},
    identifiers::{AccountId, ClientId, ClientOrderId, InstrumentId, PositionId, TraderId},
    python::{
        account::{account_any_to_pyobject, pyobject_to_account_any},
        events::order::pyobject_to_order_event,
        instruments::{instrument_any_to_pyobject, pyobject_to_instrument_any},
        orders::{order_any_to_pyobject, pyobject_to_order_any},
    },
    types::Currency,
};
use pyo3::{IntoPyObjectExt, prelude::*, types::PyBytes};

use crate::sql::{
    cache::{PostgresCacheConfig, PostgresCacheDatabase},
    queries::DatabaseQueries,
};

#[pymethods]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
impl PostgresCacheDatabase {
    #[pyo3(name = "flush_trader")]
    fn py_flush_trader(&self, py: Python<'_>, trader_id: TraderId) -> PyResult<u64> {
        py.detach(|| self.flush_trader(&trader_id).map_err(to_pyruntime_err))
    }

    #[pyo3(name = "traders")]
    fn py_traders(&self, py: Python<'_>) -> PyResult<Vec<TraderId>> {
        py.detach(|| self.traders().map_err(to_pyruntime_err))
    }

    #[getter]
    #[pyo3(name = "trader_id")]
    fn py_trader_id(&self) -> TraderId {
        self.trader_id()
    }

    #[pyo3(name = "keys_general_all", signature = (prefix=""))]
    fn py_keys_general_all(
        &self,
        py: Python<'_>,
        prefix: &str,
    ) -> PyResult<Vec<(TraderId, String)>> {
        py.detach(|| self.keys_general_all(prefix).map_err(to_pyruntime_err))
    }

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

    /// Connects to the Postgres cache database using the provided connection parameters.
    ///
    /// # Errors
    ///
    /// Returns an error if establishing the database connection fails.
    #[staticmethod]
    #[pyo3(name = "connect")]
    fn py_connect(
        py: Python<'_>,
        trader_id: TraderId,
        #[gen_stub(override_type(type_repr = "bytes"))] config_json: &[u8],
    ) -> PyResult<Self> {
        let config: PostgresCacheConfig =
            serde_json::from_slice(config_json).map_err(to_pyruntime_err)?;
        let result = py.detach(|| get_runtime().block_on(Self::connect(trader_id, config)));
        result.map_err(to_pyruntime_err)
    }

    #[pyo3(name = "close")]
    fn py_close(&mut self) -> PyResult<()> {
        self.close().map_err(to_pyruntime_err)
    }

    #[pyo3(name = "flush_db")]
    fn py_flush_db(&mut self) -> PyResult<()> {
        self.flush().map_err(to_pyruntime_err)
    }

    #[pyo3(name = "load")]
    #[gen_stub(override_return_type(type_repr = "dict[str, bytes]"))]
    fn py_load(&self, py: Python<'_>) -> PyResult<std::collections::HashMap<String, Vec<u8>>> {
        py.detach(|| self.load())
            .map(|m| {
                m.into_iter()
                    .map(|(key, value)| (key, value.to_vec()))
                    .collect()
            })
            .map_err(to_pyruntime_err)
    }

    #[pyo3(name = "load_currency")]
    fn py_load_currency(&self, code: &str) -> PyResult<Option<Currency>> {
        let result = get_runtime().block_on(async {
            DatabaseQueries::load_currency(&self.pool, &self.trader_id, code).await
        });
        result.map_err(to_pyruntime_err)
    }

    #[pyo3(name = "load_general")]
    fn py_load_general(&self, py: Python<'_>, key: &str) -> PyResult<Option<Py<PyBytes>>> {
        py.detach(|| self.load_general(key))
            .map(|value| value.map(|value| PyBytes::new(py, &value).unbind()))
            .map_err(to_pyruntime_err)
    }

    #[pyo3(name = "delete_general")]
    fn py_delete_general(&self, py: Python<'_>, key: &str) -> PyResult<u64> {
        py.detach(|| self.delete_general(key).map_err(to_pyruntime_err))
    }

    #[pyo3(name = "keys_general", signature = (prefix=""))]
    fn py_keys_general(&self, py: Python<'_>, prefix: &str) -> PyResult<Vec<String>> {
        py.detach(|| self.keys_general(prefix).map_err(to_pyruntime_err))
    }

    #[pyo3(name = "load_currencies")]
    fn py_load_currencies(&self) -> PyResult<Vec<Currency>> {
        let result = get_runtime().block_on(async {
            DatabaseQueries::load_currencies(&self.pool, &self.trader_id).await
        });
        result.map_err(to_pyruntime_err)
    }

    #[pyo3(name = "load_instrument")]
    fn py_load_instrument(
        &self,
        py: Python,
        instrument_id: InstrumentId,
    ) -> PyResult<Option<Py<PyAny>>> {
        get_runtime().block_on(async {
            let result =
                DatabaseQueries::load_instrument(&self.pool, &self.trader_id, &instrument_id)
                    .await
                    .map_err(to_pyruntime_err)?;

            match result {
                Some(instrument) => {
                    let py_object = instrument_any_to_pyobject(py, instrument)?;
                    Ok(Some(py_object))
                }
                None => Ok(None),
            }
        })
    }

    #[pyo3(name = "load_instruments")]
    fn py_load_instruments(&self, py: Python) -> PyResult<Vec<Py<PyAny>>> {
        get_runtime().block_on(async {
            let result = DatabaseQueries::load_instruments(&self.pool, &self.trader_id)
                .await
                .map_err(to_pyruntime_err)?;
            let mut instruments = Vec::new();

            for instrument in result {
                let py_object = instrument_any_to_pyobject(py, instrument)?;
                instruments.push(py_object);
            }
            Ok(instruments)
        })
    }

    #[pyo3(name = "load_order")]
    fn py_load_order(
        &self,
        py: Python,
        client_order_id: ClientOrderId,
    ) -> PyResult<Option<Py<PyAny>>> {
        get_runtime().block_on(async {
            let result = DatabaseQueries::load_order(&self.pool, &self.trader_id, &client_order_id)
                .await
                .map_err(to_pyruntime_err)?;

            match result {
                Some(order) => {
                    let py_object = order_any_to_pyobject(py, order)?;
                    Ok(Some(py_object))
                }
                None => Ok(None),
            }
        })
    }

    #[pyo3(name = "load_account")]
    fn py_load_account(&self, py: Python, account_id: AccountId) -> PyResult<Option<Py<PyAny>>> {
        get_runtime().block_on(async {
            let result = DatabaseQueries::load_account(&self.pool, &self.trader_id, &account_id)
                .await
                .map_err(to_pyruntime_err)?;

            match result {
                Some(account) => {
                    let py_object = account_any_to_pyobject(py, account)?;
                    Ok(Some(py_object))
                }
                None => Ok(None),
            }
        })
    }

    #[pyo3(name = "load_quotes")]
    fn py_load_quotes(&self, py: Python, instrument_id: InstrumentId) -> PyResult<Vec<Py<PyAny>>> {
        get_runtime().block_on(async {
            let result = DatabaseQueries::load_quotes(&self.pool, &self.trader_id, &instrument_id)
                .await
                .map_err(to_pyruntime_err)?;
            let mut quotes = Vec::new();

            for quote in result {
                let py_object = quote.into_py_any(py)?;
                quotes.push(py_object);
            }
            Ok(quotes)
        })
    }

    #[pyo3(name = "load_trades")]
    fn py_load_trades(&self, py: Python, instrument_id: InstrumentId) -> PyResult<Vec<Py<PyAny>>> {
        get_runtime().block_on(async {
            let result = DatabaseQueries::load_trades(&self.pool, &self.trader_id, &instrument_id)
                .await
                .map_err(to_pyruntime_err)?;
            let mut trades = Vec::new();

            for trade in result {
                let py_object = trade.into_py_any(py)?;
                trades.push(py_object);
            }
            Ok(trades)
        })
    }

    #[pyo3(name = "load_bars")]
    fn py_load_bars(&self, py: Python, instrument_id: InstrumentId) -> PyResult<Vec<Py<PyAny>>> {
        get_runtime().block_on(async {
            let result = DatabaseQueries::load_bars(&self.pool, &self.trader_id, &instrument_id)
                .await
                .map_err(to_pyruntime_err)?;
            let mut bars = Vec::new();

            for bar in result {
                let py_object = bar.into_py_any(py)?;
                bars.push(py_object);
            }
            Ok(bars)
        })
    }

    #[pyo3(name = "load_signals")]
    fn py_load_signals(&self, name: &str) -> PyResult<Vec<Signal>> {
        get_runtime().block_on(async {
            DatabaseQueries::load_signals(&self.pool, &self.trader_id, name)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    #[pyo3(name = "load_custom_data")]
    #[expect(clippy::needless_pass_by_value)]
    fn py_load_custom_data(&self, data_type: DataType) -> PyResult<Vec<CustomData>> {
        get_runtime()
            .block_on(async {
                DatabaseQueries::load_custom_data(&self.pool, &self.trader_id, &data_type).await
            })
            .map_err(to_pyruntime_err)
    }

    #[pyo3(name = "load_order_snapshot")]
    fn py_load_order_snapshot(
        &self,
        client_order_id: ClientOrderId,
    ) -> PyResult<Option<OrderSnapshot>> {
        get_runtime().block_on(async {
            DatabaseQueries::load_order_snapshot(&self.pool, &self.trader_id, &client_order_id)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    #[pyo3(name = "load_position_snapshot")]
    fn py_load_position_snapshot(
        &self,
        position_id: PositionId,
    ) -> PyResult<Option<PositionSnapshot>> {
        get_runtime().block_on(async {
            DatabaseQueries::load_position_snapshot(&self.pool, &self.trader_id, &position_id)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    #[pyo3(name = "add")]
    fn py_add(&self, key: String, value: Vec<u8>) -> PyResult<()> {
        self.add(key, Bytes::from(value)).map_err(to_pyruntime_err)
    }

    #[pyo3(name = "add_currency")]
    fn py_add_currency(&self, currency: Currency) -> PyResult<()> {
        self.add_currency(&currency).map_err(to_pyruntime_err)
    }

    #[pyo3(name = "add_instrument")]
    fn py_add_instrument(&self, py: Python, instrument: Py<PyAny>) -> PyResult<()> {
        let instrument_any = pyobject_to_instrument_any(py, instrument)?;
        self.add_instrument(&instrument_any)
            .map_err(to_pyruntime_err)
    }

    #[pyo3(name = "add_order")]
    #[pyo3(signature = (order, client_id=None))]
    fn py_add_order(
        &self,
        py: Python,
        order: Py<PyAny>,
        client_id: Option<ClientId>,
    ) -> PyResult<()> {
        let order_any = pyobject_to_order_any(py, order)?;
        self.add_order(&order_any, client_id)
            .map_err(to_pyruntime_err)
    }

    #[pyo3(name = "add_order_snapshot")]
    #[expect(clippy::needless_pass_by_value)]
    fn py_add_order_snapshot(&self, snapshot: OrderSnapshot) -> PyResult<()> {
        self.add_order_snapshot(&snapshot).map_err(to_pyruntime_err)
    }

    #[pyo3(name = "add_position_snapshot")]
    #[expect(clippy::needless_pass_by_value)]
    fn py_add_position_snapshot(&self, snapshot: PositionSnapshot) -> PyResult<()> {
        self.add_position_snapshot(&snapshot)
            .map_err(to_pyruntime_err)
    }

    #[pyo3(name = "add_account")]
    fn py_add_account(&self, py: Python, account: Py<PyAny>) -> PyResult<()> {
        let account_any = pyobject_to_account_any(py, account)?;
        self.add_account(&account_any).map_err(to_pyruntime_err)
    }

    #[pyo3(name = "add_quote")]
    fn py_add_quote(&self, quote: QuoteTick) -> PyResult<()> {
        self.add_quote(&quote).map_err(to_pyruntime_err)
    }

    #[pyo3(name = "add_trade")]
    fn py_add_trade(&self, trade: TradeTick) -> PyResult<()> {
        self.add_trade(&trade).map_err(to_pyruntime_err)
    }

    #[pyo3(name = "add_bar")]
    fn py_add_bar(&self, bar: Bar) -> PyResult<()> {
        self.add_bar(&bar).map_err(to_pyruntime_err)
    }

    #[pyo3(name = "add_signal")]
    #[expect(clippy::needless_pass_by_value)]
    fn py_add_signal(&self, signal: Signal) -> PyResult<()> {
        self.add_signal(&signal).map_err(to_pyruntime_err)
    }

    #[pyo3(name = "add_custom_data")]
    #[expect(clippy::needless_pass_by_value)]
    fn py_add_custom_data(&self, data: CustomData) -> PyResult<()> {
        self.add_custom_data(&data).map_err(to_pyruntime_err)
    }

    #[pyo3(name = "update_order")]
    fn py_update_order(&self, py: Python, order_event: Py<PyAny>) -> PyResult<()> {
        let event = pyobject_to_order_event(py, order_event)?;
        self.update_order(&event).map_err(to_pyruntime_err)
    }

    #[pyo3(name = "update_account")]
    fn py_update_account(&self, py: Python, order: Py<PyAny>) -> PyResult<()> {
        let order_any = pyobject_to_account_any(py, order)?;
        self.update_account(&order_any).map_err(to_pyruntime_err)
    }
}
