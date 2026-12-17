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
from nautilus_trader.test_kit.mocks.cache_database import MockCacheDatabase


@pytest.fixture(params=[False, True], ids=["memory", "backed"])
def general_cache(request):
    return Cache(database=MockCacheDatabase() if request.param else None)


def test_delete_present_and_absent(general_cache):
    general_cache.add("document", b"value")
    assert general_cache.delete("document") == 1
    assert general_cache.get("document") is None
    assert general_cache.delete("document") == 0


@pytest.mark.parametrize("key", ["", "\u00e9:key", "a:b:c"])
@pytest.mark.parametrize("value", [b"", b"\x00\xff"])
def test_empty_and_unicode_keys_and_binary_values(general_cache, key, value):
    general_cache.add(key, value)
    assert general_cache.get(key) == value
    assert general_cache.keys(key) == [key]
    assert general_cache.delete(key) == 1
    assert general_cache.get(key) is None


@pytest.mark.parametrize("prefix", ["a*", "a?", "a[", "a%", "a_", "A"])
def test_keys_literal_prefix(general_cache, prefix):
    for key in ["ab", "a*", "a?", "a[", "a%", "a_", "A"]:
        general_cache.add(key, b"value")

    assert general_cache.keys(prefix) == [prefix]
    assert general_cache.keys("missing") == []


def test_delete_acknowledges_before_memory_changes():
    class ObservingDatabase(MockCacheDatabase):
        def delete_general(self, key):
            assert cache.get(key) == b"value"
            return super().delete_general(key)

    database = ObservingDatabase()
    cache = Cache(database=database)
    cache.add("document", b"value")
    assert cache.delete("document") == 1
    assert cache.get("document") is None


def test_delete_failure_keeps_memory():
    class FailingDatabase(MockCacheDatabase):
        def delete_general(self, key):
            raise RuntimeError("delete refused")

    database = FailingDatabase()
    cache = Cache(database=database)
    cache.add("document", b"value")

    with pytest.raises(RuntimeError, match="delete refused"):
        cache.delete("document")

    assert cache.get("document") == b"value"
    assert database.general == {"document": b"value"}


def test_delete_zero_evicts_stale_memory():
    database = MockCacheDatabase()
    cache = Cache(database=database)
    cache.add("document", b"value")
    database.general.clear()
    assert cache.delete("document") == 0
    assert cache.get("document") is None


def test_delete_backend_only_key():
    database = MockCacheDatabase()
    database.general["document"] = b""
    cache = Cache(database=database)
    assert cache.get("document") is None
    assert cache.delete("document") == 1
    assert database.general == {}


def test_keys_union_is_sorted_unique_and_listing_is_read_only():
    database = MockCacheDatabase()
    cache = Cache(database=database)
    cache.add("queued", b"value")
    cache.add("shared", b"value")
    database.general.pop("queued")
    database.general["backend"] = b""
    before = database.general.copy()
    result = cache.keys()
    assert result == ["backend", "queued", "shared"]
    result.append("caller-owned")
    assert cache.keys() == ["backend", "queued", "shared"]
    assert database.general == before
    assert cache.get("backend") is None
    assert cache.get("queued") == b"value"


def test_keys_backend_failure_raises():
    class FailingDatabase(MockCacheDatabase):
        def keys_general(self, prefix=""):
            raise RuntimeError("listing refused")

    cache = Cache(database=FailingDatabase())
    cache.add("document", b"value")

    with pytest.raises(RuntimeError, match="listing refused"):
        cache.keys()

    assert cache.get("document") == b"value"


def test_database_less_round_trip():
    cache = Cache()
    cache.add("", b"")
    assert cache.keys() == [""]
    assert cache.delete("") == 1
    assert cache.keys() == []


@pytest.mark.parametrize("value", [None, b"key", 1])
def test_new_operations_reject_non_strings(general_cache, value):
    with pytest.raises((TypeError, ValueError)):
        general_cache.delete(value)

    with pytest.raises((TypeError, ValueError)):
        general_cache.keys(value)


def test_mock_general_contract():
    database = MockCacheDatabase()
    assert database.load_general("") is None
    database.add("", b"")
    assert database.load_general("") == b""
    assert database.keys_general() == [""]
    assert database.delete_general("") == 1
    assert database.delete_general("") == 0
