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

//! Database-wide general-document access borrowed from a cache.

use bytes::Bytes;
use nautilus_model::identifiers::TraderId;

use super::Cache;

#[derive(Debug, thiserror::Error)]
pub(crate) enum CacheDatabaseViewError {
    #[error("cache has no database")]
    NoDatabase,
    #[error("cache database is closed")]
    Closed,
}

/// A borrowed database-wide view addressed by trader and local general key.
#[derive(Debug)]
pub struct CacheDatabaseView<'a> {
    cache: &'a mut Cache,
}

impl<'a> CacheDatabaseView<'a> {
    /// Flushes one trader, clearing local memory only for the originating owner.
    ///
    /// # Errors
    ///
    /// Returns backend errors without changing memory.
    ///
    /// # Panics
    ///
    /// Panics if the view loses its required database.
    pub fn flush_trader(&mut self, trader_id: &TraderId) -> anyhow::Result<u64> {
        let database = self
            .cache
            .database
            .as_ref()
            .expect("view requires a database");
        let deleted = database.flush_trader(trader_id)?;
        if *trader_id == database.trader_id() {
            self.cache.reset();
            self.cache.currencies.clear();
            self.cache.instruments.clear();
            self.cache.synthetics.clear();
        }
        Ok(deleted)
    }

    /// Lists traders holding storage without adding memory-only owners.
    ///
    /// # Errors
    ///
    /// Returns backend listing errors.
    ///
    /// # Panics
    ///
    /// Panics if the view loses its required database.
    pub fn traders(&self) -> anyhow::Result<Vec<TraderId>> {
        self.cache
            .database
            .as_ref()
            .expect("view requires a database")
            .traders()
    }

    pub(super) fn new(cache: &'a mut Cache) -> Self {
        Self { cache }
    }

    /// Lists stored owner/key pairs together with the originating cache's memory keys.
    ///
    /// # Errors
    ///
    /// Returns backend listing errors without substituting a memory-only answer.
    ///
    /// # Panics
    ///
    /// Panics if the borrowed cache loses its required database.
    pub fn keys(&self, prefix: &str) -> anyhow::Result<Vec<(TraderId, String)>> {
        let database = self
            .cache
            .database
            .as_ref()
            .expect("view requires a database");
        let mut keys = database.keys_general_all(prefix)?;
        let owner = database.trader_id();
        keys.extend(
            self.cache
                .general
                .keys()
                .filter(|key| key.starts_with(prefix))
                .map(|key| (owner, key.clone())),
        );
        keys.sort_by(|left, right| {
            left.0
                .as_str()
                .cmp(right.0.as_str())
                .then_with(|| left.1.cmp(&right.1))
        });
        keys.dedup();
        Ok(keys)
    }

    /// Reads one addressed document from storage without hydrating the cache.
    ///
    /// # Errors
    ///
    /// Returns backend read errors.
    ///
    /// # Panics
    ///
    /// Panics if the borrowed cache loses its required database.
    pub fn load(&self, trader_id: &TraderId, key: &str) -> anyhow::Result<Option<Bytes>> {
        self.cache
            .database
            .as_ref()
            .expect("view requires a database")
            .load_general_for(trader_id, key)
    }

    /// Deletes one addressed document, evicting only the originating trader's memory.
    ///
    /// # Errors
    ///
    /// Returns backend errors without changing memory.
    ///
    /// # Panics
    ///
    /// Panics if the borrowed cache loses its required database.
    pub fn delete(&mut self, trader_id: &TraderId, key: &str) -> anyhow::Result<u64> {
        let database = self
            .cache
            .database
            .as_ref()
            .expect("view requires a database");
        let deleted = database.delete_general_for(trader_id, key)?;

        if *trader_id == database.trader_id() {
            self.cache.general.remove(key);
        }
        Ok(deleted)
    }
}
