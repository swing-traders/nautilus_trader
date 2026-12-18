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

import json

import pytest

from nautilus_trader.cache import adapter
from nautilus_trader.cache.config import CacheConfig
from nautilus_trader.common.config import DatabaseConfig
from nautilus_trader.model.identifiers import TraderId


class PostgresBridgeDouble:
    def __init__(self):
        self.connected = []
        self.closed = 0
        self.flushed = []
        self.trader_error = None
        self.values = {}

    def connect(self, trader_id, config_json):
        self.connected.append((str(trader_id), json.loads(config_json)))
        return self

    def keys_general_all(self, prefix=""):
        from nautilus_trader.core import nautilus_pyo3

        return [(nautilus_pyo3.TraderId("OTHER-002"), key) for key in self.keys_general(prefix)]

    def load_general_for(self, trader_id, key):
        assert str(trader_id) == "OTHER-002"
        return self.load_general(key)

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

    def add(self, key, value):
        self.values[key] = value

    def load(self):
        return self.values.copy()

    def load_general(self, key):
        return self.values.get(key)

    def delete_general(self, key):
        deleted = int(key in self.values)
        self.values.pop(key, None)
        return deleted

    def keys_general(self, prefix=""):
        return sorted(key for key in self.values if key.startswith(prefix))


def test_postgres_adapter_forwards_owner_and_complete_connection_config(monkeypatch):
    backing = PostgresBridgeDouble()
    monkeypatch.setattr(adapter, "PostgresCacheDatabase", backing)
    config = CacheConfig(
        database=DatabaseConfig(
            type="postgres",
            host="test-host",
            port=6543,
            username="test-user",
            password="test-password",
            database="test-database",
            ssl=True,
            connection_timeout=3,
            response_timeout=4,
            number_of_retries=5,
            exponent_base=6,
            max_delay=7,
            factor=8,
        ),
    )
    database = adapter.CachePostgresAdapter(TraderId("TESTER-000"), config)
    assert backing.connected == [
        (
            "TESTER-000",
            {
                "host": "test-host",
                "port": 6543,
                "username": "test-user",
                "password": "test-password",
                "database": "test-database",
                "ssl": True,
                "connection_timeout": 3,
                "response_timeout": 4,
                "number_of_retries": 5,
                "exponent_base": 6,
                "max_delay": 7,
                "factor": 8,
            },
        ),
    ]
    database.add("", b"")
    assert database.load() == {"": b""}
    assert database.load_general("") == b""
    assert database.load_general("missing") is None
    assert database.keys_general() == [""]
    assert database.delete_general("") == 1
    assert database.delete_general("") == 0
    database.close()
    database.dispose()
    assert backing.closed == 2


def test_postgres_adapter_refuses_instance_namespace_before_connect(monkeypatch):
    backing = PostgresBridgeDouble()
    monkeypatch.setattr(adapter, "PostgresCacheDatabase", backing)
    with pytest.raises(ValueError, match="use_instance_id"):
        adapter.CachePostgresAdapter(
            TraderId("TESTER-000"),
            CacheConfig(use_instance_id=True),
        )
    assert backing.connected == []


def test_postgres_addressed_facade_converts_native_owners(monkeypatch):
    backing = PostgresBridgeDouble()
    backing.values["document"] = b""
    monkeypatch.setattr(adapter, "PostgresCacheDatabase", backing)
    database = adapter.CachePostgresAdapter(TraderId("FIRST-001"), CacheConfig())
    other = TraderId("OTHER-002")
    assert database.trader_id == TraderId("FIRST-001")
    assert database.keys_general_all() == [(other, "document")]
    assert database.load_general_for(other, "document") == b""
    assert database.delete_general_for(other, "document") == 1
    with pytest.raises(AttributeError):
        database.trader_id = other


def test_postgres_trader_bridge_preserves_count_width_and_typed_owners(monkeypatch):
    backing = PostgresBridgeDouble()
    monkeypatch.setattr(adapter, "PostgresCacheDatabase", backing)
    database = adapter.CachePostgresAdapter(TraderId("TESTER-000"))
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
        with pytest.raises(TypeError):
            database.flush_trader(invalid)
