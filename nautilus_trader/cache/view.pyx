# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------

from nautilus_trader.cache.cache cimport Cache
from nautilus_trader.core.correctness cimport Condition
from nautilus_trader.model.identifiers cimport TraderId


cdef class CacheDatabaseView:
    """Database-wide general documents addressed by trader and local key."""

    def __init__(self, Cache cache not None) -> None:
        if cache._database is None:
            raise ValueError("cache has no database")
        if cache._disposed:
            raise RuntimeError("cache database is closed")
        self._cache = cache

    cpdef list keys(self, str prefix=""):
        """List stored addresses and the originating trader's memory keys."""
        if self._cache._disposed:
            raise RuntimeError("cache database is closed")
        Condition.not_none(prefix, "prefix")
        cdef dict owners = {}
        cdef TraderId trader_id
        cdef str key
        for trader_id, key in self._cache._database.keys_general_all(prefix):
            owners[(str(trader_id), key)] = trader_id
        trader_id = self._cache._database.trader_id
        for key in self._cache._general:
            if key.startswith(prefix):
                owners[(str(trader_id), key)] = trader_id
        return [(owners[address], address[1]) for address in sorted(owners)]

    cpdef object load(self, TraderId trader_id, str key):
        """Read a stored document without changing the cache."""
        if self._cache._disposed:
            raise RuntimeError("cache database is closed")
        Condition.not_none(trader_id, "trader_id")
        Condition.not_none(key, "key")
        return self._cache._database.load_general_for(trader_id, key)

    cpdef int delete(self, TraderId trader_id, str key) except -1:
        """Delete an addressed document after acknowledgement."""
        if self._cache._disposed:
            raise RuntimeError("cache database is closed")
        Condition.not_none(trader_id, "trader_id")
        Condition.not_none(key, "key")
        cdef int deleted = self._cache._database.delete_general_for(trader_id, key)
        if trader_id == self._cache._database.trader_id:
            self._cache._general.pop(key, None)
        return deleted

    cpdef object flush_trader(self, TraderId trader_id):
        """Flush one stored trader and evict matching local memory after acknowledgement."""
        if self._cache._disposed:
            raise RuntimeError("cache database is closed")
        Condition.not_none(trader_id, "trader_id")
        cdef object deleted = self._cache._database.flush_trader(trader_id)
        if trader_id == self._cache._database.trader_id:
            self._cache.reset()
            self._cache._currencies.clear()
            self._cache._instruments.clear()
            self._cache._synthetics.clear()
            self._cache._xrate_symbols.clear()
        return deleted

    cpdef list traders(self):
        """List only traders holding persisted state."""
        if self._cache._disposed:
            raise RuntimeError("cache database is closed")
        return self._cache._database.traders()
