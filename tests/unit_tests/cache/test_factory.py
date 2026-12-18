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


import pytest

from nautilus_trader.cache import factory
from nautilus_trader.cache.config import CacheConfig
from nautilus_trader.common.config import DatabaseConfig
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.model.identifiers import TraderId
from nautilus_trader.test_kit.mocks.cache_database import MockCacheDatabase


@pytest.mark.parametrize("kind", ["redis", "postgres"])
def test_factory_forwards_complete_config_without_load_or_flush(monkeypatch, kind):
    calls = []

    class RecordingDatabase(MockCacheDatabase):
        def __init__(self, *, trader_id, config, **kwargs):
            super().__init__(trader_id)
            calls.append((config, kwargs))
            self.closed = 0

        def load(self):
            raise AssertionError("implicit load")

        def flush(self):
            raise AssertionError("implicit flush")

        def close(self):
            self.closed += 1

    monkeypatch.setattr(
        factory,
        "CacheDatabaseAdapter" if kind == "redis" else "CachePostgresAdapter",
        RecordingDatabase,
    )
    config = CacheConfig(
        database=DatabaseConfig(type=kind, host="host", password="secret", response_timeout=7)
    )
    cache = factory.create_cache(config=config, trader_id=TraderId("FACTORY-001"))
    assert calls[0][0] is config
    assert cache.keys() == []
    cache.add("key", b"value")
    assert cache.get("key") == b"value"
    cache.dispose()


def test_factory_memory_only_and_explicit_lifecycle():
    cache = factory.create_cache(config=CacheConfig(), trader_id=TraderId("FACTORY-001"))
    cache.add("", b"")
    assert cache.get("") == b""
    assert cache.delete("") == 1
    cache.dispose()


@pytest.mark.parametrize(
    ("config", "match"),
    [
        (CacheConfig(flush_on_start=True), "flush_on_start"),
        (CacheConfig(use_instance_id=True), "instance_id"),
        (CacheConfig(database=DatabaseConfig(type="unknown")), "Unrecognized"),
        (CacheConfig(database=DatabaseConfig(type="redis", database="named")), "Redis database"),
        (
            CacheConfig(database=DatabaseConfig(type="postgres"), use_instance_id=True),
            "use_instance_id",
        ),
    ],
)
def test_factory_refuses_invalid_configuration_before_connect(monkeypatch, config, match):
    def no_connection(**kwargs):
        raise AssertionError("unexpected connection")

    monkeypatch.setattr(factory, "CacheDatabaseAdapter", no_connection)
    monkeypatch.setattr(factory, "CachePostgresAdapter", no_connection)
    with pytest.raises(ValueError, match=match):
        factory.create_cache(
            config=config,
            trader_id=TraderId("FACTORY-001"),
            instance_id=None if match == "instance_id" else UUID4(),
        )


def test_factory_closes_facade_when_cache_construction_fails(monkeypatch):
    class Database(MockCacheDatabase):
        closed = False

        def close(self):
            self.closed = True

    database = Database()
    monkeypatch.setattr(factory, "_create_cache_database", lambda **kwargs: database)

    def fail(**kwargs):
        raise ValueError("cache construction refused")

    monkeypatch.setattr(factory, "Cache", fail)
    with pytest.raises(ValueError, match="construction refused"):
        factory.create_cache(config=CacheConfig(), trader_id=database.trader_id)
    assert database.closed


def test_factory_preserves_explicit_instance_id(monkeypatch):
    seen = []

    def make(**kwargs):
        seen.append(kwargs)
        return MockCacheDatabase(kwargs["trader_id"])

    monkeypatch.setattr(factory, "CacheDatabaseAdapter", make)
    instance_id = UUID4()
    cache = factory.create_cache(
        config=CacheConfig(database=DatabaseConfig(), use_instance_id=True),
        trader_id=TraderId("FACTORY-001"),
        instance_id=instance_id,
    )
    assert seen[0]["instance_id"] is instance_id
    cache.dispose()


@pytest.mark.parametrize("kind", ["redis", "postgres"])
def test_factory_management_owner_is_absent_until_state_is_written(monkeypatch, kind):
    class Database(MockCacheDatabase):
        def __init__(self, *, trader_id, config, **kwargs):
            super().__init__(trader_id)

        def load(self):
            raise AssertionError("implicit load")

        def flush(self):
            raise AssertionError("implicit database flush")

    monkeypatch.setattr(
        factory, "CacheDatabaseAdapter" if kind == "redis" else "CachePostgresAdapter", Database
    )
    owner = TraderId("MANAGEMENT-001")
    cache = factory.create_cache(
        config=CacheConfig(database=DatabaseConfig(type=kind)), trader_id=owner
    )
    view = cache.database_view()
    assert view.traders() == []
    cache.add("native-state", b"opaque")
    assert view.traders() == [owner]
    assert view.flush_trader(owner) == 1
    assert view.traders() == []
