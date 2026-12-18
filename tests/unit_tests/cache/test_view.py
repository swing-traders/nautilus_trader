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

from nautilus_trader.cache.cache import Cache
from nautilus_trader.cache.view import CacheDatabaseView
from nautilus_trader.model.identifiers import TraderId
from nautilus_trader.test_kit.mocks.cache_database import MockCacheDatabase


@pytest.fixture
def shared_caches():
    first = TraderId("FIRST-001")
    second = TraderId("SECOND-002")
    values = {
        first: {"positions:ledger": b"first", "": b""},
        second: {"positions:ledger": b"\x00\xff"},
    }
    backend = MockCacheDatabase(first, values)
    cache = Cache(database=backend)
    cache.cache_general()
    return cache, backend, first, second


def test_view_requires_database():
    with pytest.raises(ValueError, match="cache has no database"):
        Cache().database_view()
    with pytest.raises(ValueError, match="cache has no database"):
        CacheDatabaseView(Cache())


def test_view_pairs_are_sorted_literal_and_owned_lists(shared_caches):
    cache, backend, first, second = shared_caches
    cache.add("positions:queued", b"")
    backend.general["a*"] = b"invalid payload remains addressable"
    view = cache.database_view()
    assert view.keys("positions:") == [
        (first, "positions:ledger"),
        (first, "positions:queued"),
        (second, "positions:ledger"),
    ]
    assert view.keys("a*") == [(first, "a*")]
    result = view.keys()
    result.clear()
    assert view.keys()
    assert cache.get("a*") is None


def test_view_reads_storage_without_hydration_and_preserves_empty(shared_caches):
    cache, backend, first, second = shared_caches
    backend.general["positions:ledger"] = b"external"
    view = cache.database_view()
    assert view.load(first, "positions:ledger") == b"external"
    assert view.load(first, "") == b""
    assert view.load(second, "positions:ledger") == b"\x00\xff"
    assert view.load(second, "missing") is None
    assert cache.get("positions:ledger") == b"first"


def test_view_delete_is_addressed_and_zero_evicts_stale_memory(shared_caches):
    cache, backend, first, second = shared_caches
    view = cache.database_view()
    assert view.delete(second, "positions:ledger") == 1
    assert cache.get("positions:ledger") == b"first"
    backend.general.pop("positions:ledger")
    assert view.delete(first, "positions:ledger") == 0
    assert cache.get("positions:ledger") is None
    assert view.delete(first, "") == 1
    assert view.delete(first, "") == 0


def test_view_keeps_owner_alive_and_refuses_after_dispose(shared_caches):
    cache, _, first, _ = shared_caches
    view = cache.database_view()
    cache.dispose()

    for action in (
        lambda: view.keys(),
        lambda: view.load(first, ""),
        lambda: view.delete(first, ""),
    ):
        with pytest.raises(RuntimeError, match="cache database is closed"):
            action()
    with pytest.raises(RuntimeError, match="cache database is closed"):
        cache.database_view()
    cache = Cache(database=MockCacheDatabase())
    cache.add("owned", b"value")
    view = cache.database_view()
    del cache
    assert view.load(TraderId("TESTER-000"), "owned") == b"value"


class RefusingDatabase(MockCacheDatabase):
    def keys_general_all(self, prefix=""):
        raise RuntimeError("listing refused")

    def load_general_for(self, trader_id, key):
        raise RuntimeError("read refused")

    def delete_general_for(self, trader_id, key):
        assert self.cache.get(key) == b"memory"
        raise RuntimeError("delete refused")


def test_view_failures_preserve_memory_and_never_fall_back():
    database = RefusingDatabase()
    cache = Cache(database=database)
    database.cache = cache
    cache.add("document", b"memory")
    view = cache.database_view()
    with pytest.raises(RuntimeError, match="listing refused"):
        view.keys()
    with pytest.raises(RuntimeError, match="read refused"):
        view.load(database.trader_id, "document")
    with pytest.raises(RuntimeError, match="delete refused"):
        view.delete(database.trader_id, "document")
    assert cache.get("document") == b"memory"


@pytest.mark.parametrize("value", [None, 1, b"key"])
def test_view_argument_types_are_checked(shared_caches, value):
    cache, _, first, _ = shared_caches
    view = cache.database_view()
    with pytest.raises((TypeError, ValueError)):
        view.keys(value)
    with pytest.raises((TypeError, ValueError)):
        view.load(first, value)
    with pytest.raises((TypeError, ValueError)):
        view.delete(value, "key")


def test_trader_view_uses_storage_only_and_preserves_other_owner_memory():
    first = TraderId("A-001")
    second = TraderId("B-001")
    collections = {second: {"currencies": {"USD": b"invalid-definition"}}}
    database = MockCacheDatabase(first, collections_by_trader=collections)
    cache = Cache(database=database)
    view = cache.database_view()
    assert view.traders() == [second]
    cache.add("document", b"memory")
    assert view.traders() == [first, second]
    assert view.flush_trader(second) == 1
    assert cache.get("document") == b"memory"
    database.general.clear()
    assert view.traders() == []
    assert view.flush_trader(first) == 0
    assert cache.get("document") is None
    cache.add("later", b"value")
    assert view.traders() == [first]
    assert all(isinstance(owner, TraderId) for owner in view.traders())
    result = view.traders()
    result.clear()
    assert view.traders() == [first]


@pytest.mark.parametrize("target", [None, "A-001", 1, b"A-001"])
def test_trader_flush_rejects_untyped_targets(shared_caches, target):
    cache, _, _, _ = shared_caches
    with pytest.raises((TypeError, ValueError)):
        cache.database_view().flush_trader(target)


def test_trader_listing_failure_never_falls_back_to_memory():
    class FailingDatabase(MockCacheDatabase):
        def traders(self):
            raise RuntimeError("trader listing refused")

    cache = Cache(database=FailingDatabase())
    cache.add("document", b"memory")
    with pytest.raises(RuntimeError, match="trader listing refused"):
        cache.database_view().traders()
    assert cache.get("document") == b"memory"
