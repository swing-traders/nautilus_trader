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

//! Python database-wide views retain their originating cache owner.

use std::{cell::RefCell, rc::Rc};

use nautilus_core::python::{to_pyruntime_err, to_pyvalue_err};
use nautilus_model::identifiers::TraderId;
use pyo3::{prelude::*, types::PyBytes};

use crate::cache::{Cache, CacheDatabaseViewError};

#[derive(Debug)]
enum CacheOwner {
    Direct(Py<Cache>),
    Shared(Rc<RefCell<Cache>>),
}

/// Database-wide general documents addressed by trader and local key.
#[derive(Debug)]
#[pyclass(
    name = "CacheDatabaseView",
    module = "nautilus_trader.core.nautilus_pyo3.common",
    unsendable
)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.common")]
pub struct PyCacheDatabaseView {
    owner: CacheOwner,
}

fn construction_error(e: anyhow::Error) -> PyErr {
    match e.downcast_ref::<CacheDatabaseViewError>() {
        Some(CacheDatabaseViewError::NoDatabase) => to_pyvalue_err(e),
        _ => to_pyruntime_err(e),
    }
}

impl PyCacheDatabaseView {
    pub(crate) fn direct(py: Python<'_>, cache: Py<Cache>) -> PyResult<Self> {
        let view = Self {
            owner: CacheOwner::Direct(cache),
        };
        view.with_cache(py, |cache| {
            cache
                .database_view()
                .map(|_| ())
                .map_err(construction_error)
        })?;
        Ok(view)
    }

    pub(crate) fn shared(py: Python<'_>, cache: Rc<RefCell<Cache>>) -> PyResult<Self> {
        let view = Self {
            owner: CacheOwner::Shared(cache),
        };
        view.with_cache(py, |cache| {
            cache
                .database_view()
                .map(|_| ())
                .map_err(construction_error)
        })?;
        Ok(view)
    }

    fn with_cache<T>(
        &self,
        py: Python<'_>,
        operation: impl FnOnce(&mut Cache) -> PyResult<T>,
    ) -> PyResult<T> {
        match &self.owner {
            CacheOwner::Direct(cache) => {
                let mut cache = cache.try_borrow_mut(py).map_err(to_pyruntime_err)?;
                operation(&mut cache)
            }
            CacheOwner::Shared(cache) => {
                let mut cache = cache.try_borrow_mut().map_err(to_pyruntime_err)?;
                operation(&mut cache)
            }
        }
    }
}

#[pymethods]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
impl PyCacheDatabaseView {
    #[pyo3(name = "flush_trader")]
    fn py_flush_trader(&self, py: Python<'_>, trader_id: TraderId) -> PyResult<u64> {
        self.with_cache(py, |cache| {
            cache
                .database_view()
                .and_then(|mut view| view.flush_trader(&trader_id))
                .map_err(to_pyruntime_err)
        })
    }

    #[pyo3(name = "traders")]
    fn py_traders(&self, py: Python<'_>) -> PyResult<Vec<TraderId>> {
        self.with_cache(py, |cache| {
            cache
                .database_view()
                .and_then(|view| view.traders())
                .map_err(to_pyruntime_err)
        })
    }

    #[pyo3(name = "keys", signature = (prefix=""))]
    fn py_keys(&self, py: Python<'_>, prefix: &str) -> PyResult<Vec<(TraderId, String)>> {
        self.with_cache(py, |cache| {
            cache
                .database_view()
                .and_then(|view| view.keys(prefix))
                .map_err(to_pyruntime_err)
        })
    }

    #[pyo3(name = "load")]
    fn py_load(
        &self,
        py: Python<'_>,
        trader_id: TraderId,
        key: &str,
    ) -> PyResult<Option<Py<PyBytes>>> {
        let value = self.with_cache(py, |cache| {
            cache
                .database_view()
                .and_then(|view| view.load(&trader_id, key))
                .map_err(to_pyruntime_err)
        })?;
        Ok(value.map(|value| PyBytes::new(py, &value).unbind()))
    }

    #[pyo3(name = "delete")]
    fn py_delete(&self, py: Python<'_>, trader_id: TraderId, key: &str) -> PyResult<u64> {
        self.with_cache(py, |cache| {
            cache
                .database_view()
                .and_then(|mut view| view.delete(&trader_id, key))
                .map_err(to_pyruntime_err)
        })
    }
}
