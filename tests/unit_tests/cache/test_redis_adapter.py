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

import msgspec
import pytest

from nautilus_trader.cache import database as database_module
from nautilus_trader.cache.cache import Cache
from nautilus_trader.cache.config import CacheConfig
from nautilus_trader.common.config import DatabaseConfig
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.model.identifiers import TraderId
from nautilus_trader.serialization.serializer import MsgSpecSerializer


class RedisBridgeDouble:
    def __init__(self):
        self.values = {"": b"", "positions:ledger": b"value"}
        self.reads = []
        self.closed = 0
        self.flushed = []
        self.trader_error = None
        self.scan_error = None

    def keys_general(self, prefix=""):
        if self.scan_error is not None:
            raise self.scan_error
        return sorted(
            key
            for key, value in self.values.items()
            if key.startswith(prefix) and isinstance(value, bytes)
        )

    def load_general_documents(self):
        documents = {}

        for key in sorted(self.values):
            value = self.read_general(key)
            if value is not None:
                documents[key] = value
        return documents

    def read_general(self, key):
        self.reads.append(key)
        value = self.values.get(key)
        if isinstance(value, RuntimeError):
            raise value
        return value

    def delete_general(self, key):
        deleted = int(key in self.values)
        self.values.pop(key, None)
        return deleted

    def keys_general_all(self, prefix=""):
        from nautilus_trader.core import nautilus_pyo3

        return [(nautilus_pyo3.TraderId("OTHER-002"), key) for key in self.keys_general(prefix)]

    def load_general_for(self, trader_id, key):
        assert str(trader_id) == "OTHER-002"
        return self.read_general(key)

    def delete_general_for(self, trader_id, key):
        assert str(trader_id) == "OTHER-002"
        return self.delete_general(key)

    def flush_trader(self, trader_id):
        from nautilus_trader.core import nautilus_pyo3

        assert isinstance(trader_id, nautilus_pyo3.TraderId)
        self.flushed.append(str(trader_id))
        if self.trader_error is not None:
            raise self.trader_error
        return 2**40

    def traders(self):
        from nautilus_trader.core import nautilus_pyo3

        if self.trader_error is not None:
            raise self.trader_error
        return [nautilus_pyo3.TraderId("OTHER-002")]

    def close(self):
        self.closed += 1


@pytest.fixture(params=[False, True], ids=["stable", "instance"])
def redis_facade(monkeypatch, request):
    backing = RedisBridgeDouble()
    monkeypatch.setattr(database_module.nautilus_pyo3, "RedisCacheDatabase", lambda **_: backing)
    database = database_module.CacheDatabaseAdapter(
        trader_id=TraderId("desk:alpha-001"),
        instance_id=UUID4(),
        serializer=MsgSpecSerializer(encoding=msgspec.json),
        config=CacheConfig(
            database=DatabaseConfig(),
            use_instance_id=request.param,
        ),
    )
    return database, backing


def test_redis_facade_uses_local_keys_and_strict_single_document_reads(redis_facade):
    database, backing = redis_facade
    cache = Cache(database=database)
    cache.cache_general()
    assert backing.reads == ["", "positions:ledger"]
    assert cache.get("") == b""
    assert cache.get("positions:ledger") == b"value"
    assert database.load_general("") == b""
    assert cache.keys("positions:") == ["positions:ledger"]
    backing.values["backend"] = b""
    assert cache.keys() == ["", "backend", "positions:ledger"]
    assert cache.get("backend") is None
    assert cache.delete("positions:ledger") == 1
    assert cache.get("positions:ledger") is None
    assert cache.delete("positions:ledger") == 0
    cache.dispose()
    assert backing.closed == 1


def test_redis_reload_and_listing_failures_keep_memory(redis_facade):
    database, backing = redis_facade
    cache = Cache(database=database)
    cache.cache_general()
    backing.values["positions:ledger"] = RuntimeError("WRONGTYPE")
    assert backing.keys_general() == [""]

    with pytest.raises(RuntimeError, match="WRONGTYPE"):
        cache.cache_general()

    assert cache.get("positions:ledger") == b"value"
    backing.scan_error = RuntimeError("scan refused")

    with pytest.raises(RuntimeError, match="scan refused"):
        cache.keys()

    assert cache.get("positions:ledger") == b"value"


def test_redis_addressed_facade_converts_native_owners(redis_facade):
    database, _ = redis_facade
    other = TraderId("OTHER-002")
    assert database.keys_general_all("positions:") == [(other, "positions:ledger")]
    assert database.load_general_for(other, "") == b""
    assert database.delete_general_for(other, "positions:ledger") == 1


def test_redis_trader_bridge_preserves_count_width_and_typed_owners(redis_facade):
    database, backing = redis_facade
    owner = TraderId("OTHER-002")
    assert database.flush_trader(owner) == 2**40
    assert backing.flushed == ["OTHER-002"]
    assert database.traders() == [owner]
    assert isinstance(database.traders()[0], TraderId)
    backing.trader_error = RuntimeError("backend refused")
    with pytest.raises(RuntimeError, match="backend refused"):
        database.flush_trader(owner)
    with pytest.raises(RuntimeError, match="backend refused"):
        database.traders()
    for invalid in [None, "OTHER-002"]:
        with pytest.raises((TypeError, ValueError)):
            database.flush_trader(invalid)
