import pytest

from nautilus_trader.cache.cache import Cache
from nautilus_trader.cache.config import CacheConfig
from nautilus_trader.model.currencies import USD
from nautilus_trader.test_kit.mocks.cache_database import MockCacheDatabase
from nautilus_trader.test_kit.providers import TestInstrumentProvider


class RecordingDatabase(MockCacheDatabase):
    def __init__(self):
        super().__init__()
        self.cache = None
        self.instrument = TestInstrumentProvider.default_fx_ccy("AUD/USD")
        self.synthetic = TestInstrumentProvider.synthetic_instrument()
        self.failure = None
        self.count = None
        self.observed = []

    def flush_trader(self, trader_id):
        self.observed.append(trader_id)
        assert self.cache.get("document") == b"memory"
        assert self.cache.instrument(self.instrument.id) == self.instrument
        assert self.cache.synthetic(self.synthetic.id) == self.synthetic
        if self.failure is not None:
            self.general.clear()
            raise self.failure
        result = super().flush_trader(trader_id)
        return result if self.count is None else self.count


def seeded_cache(database=None, drop=False):
    cache = Cache(database=database, config=CacheConfig(drop_instruments_on_reset=drop))
    instrument = TestInstrumentProvider.default_fx_ccy("AUD/USD")
    synthetic = TestInstrumentProvider.synthetic_instrument()
    cache.add("document", b"memory")
    cache.add_currency(USD)
    cache.add_instrument(instrument)
    cache.add_synthetic(synthetic)
    cache.set_mark_xrate(USD, instrument.base_currency, 1.0)
    if database is not None:
        database.cache = cache
    return cache, instrument, synthetic


@pytest.mark.parametrize("drop", [False, True])
@pytest.mark.parametrize("count", [None, 0, 2**40])
def test_acknowledged_flush_clears_definitions_and_memory_after_backend(drop, count):
    database = RecordingDatabase()
    database.count = count
    cache, instrument, synthetic = seeded_cache(database, drop)
    expected = len(database.general) + sum(
        len(values) for values in database._collections_by_trader[database.trader_id].values()
    )
    result = cache.flush_trader()
    assert result == (expected if count is None else count)
    assert database.observed == [database.trader_id]
    assert cache.keys() == []
    assert cache.instrument(instrument.id) is None
    assert cache.synthetic(synthetic.id) is None
    assert cache.get_mark_xrate(USD, instrument.base_currency) is None
    cache.add("usable", b"again")
    assert cache.get("usable") == b"again"
    assert cache.database_view().traders() == [database.trader_id]


@pytest.mark.parametrize(
    "message",
    [
        "partial Redis failure after 256 keys",
        "command channel closed",
        "require use_trader_prefix=True",
    ],
)
def test_failed_flush_preserves_all_seeded_memory_and_definitions(message):
    database = RecordingDatabase()
    database.failure = RuntimeError(message)
    cache, instrument, synthetic = seeded_cache(database)
    with pytest.raises(RuntimeError, match=message):
        cache.flush_trader()
    assert cache.get("document") == b"memory"
    assert cache.instrument(instrument.id) == instrument
    assert cache.synthetic(synthetic.id) == synthetic
    assert cache.get_mark_xrate(USD, instrument.base_currency) == 1.0


@pytest.mark.parametrize("drop", [False, True])
def test_database_less_flush_clears_local_state_and_keeps_view_refusal(drop):
    cache, instrument, synthetic = seeded_cache(drop=drop)
    assert cache.flush_trader() == 0
    assert cache.keys() == []
    assert cache.instrument(instrument.id) is None
    assert cache.synthetic(synthetic.id) is None
    with pytest.raises(ValueError, match="cache has no database"):
        cache.database_view()


def test_disposed_flush_and_view_operations_refuse():
    database = MockCacheDatabase()
    cache = Cache(database=database)
    view = cache.database_view()
    cache.dispose()
    for operation in [
        cache.flush_trader,
        view.traders,
        lambda: view.flush_trader(database.trader_id),
    ]:
        with pytest.raises(RuntimeError, match="cache database is closed"):
            operation()


@pytest.mark.parametrize(
    "collection",
    [
        "currencies",
        "instruments",
        "synthetics",
        "accounts",
        "orders",
        "positions",
        "order_states",
        "position_states",
        "_index_order_position",
        "_index_order_client",
        "health",
        "future",
    ],
)
def test_each_mock_collection_is_owned_and_discovered_without_decoding(collection):
    from nautilus_trader.model.identifiers import TraderId

    first = TraderId("A-001")
    second = TraderId("B-001")
    management = TraderId("MANAGEMENT-001")
    collections = {
        first: {collection: {"same-id": b"\x00\xfffirst"}},
        second: {collection: {"same-id": b"\x00\xffsecond"}},
    }
    database = MockCacheDatabase(management, collections_by_trader=collections)
    cache = Cache(database=database)
    cache.add("memory-only", b"stale")
    database.general.clear()
    view = cache.database_view()
    assert view.traders() == [first, second]
    assert view.flush_trader(first) == 1
    assert collections[second][collection] == {"same-id": b"\x00\xffsecond"}
    assert cache.get("memory-only") == b"stale"
    assert view.traders() == [second]
    assert view.flush_trader(first) == 0


def test_mock_heartbeat_state_is_shared_by_owner_and_includes_timestamp_zero():
    import pandas as pd

    from nautilus_trader.model.identifiers import TraderId

    owner = TraderId("A-001")
    collections = {}
    writer = MockCacheDatabase(owner, collections_by_trader=collections)
    manager = MockCacheDatabase(TraderId("MANAGEMENT-001"), collections_by_trader=collections)
    assert manager.traders() == []
    for timestamp in [0, 1]:
        writer.heartbeat(pd.Timestamp(timestamp))
        assert writer.last_heartbeat == timestamp
        assert manager.traders() == [owner]
        assert manager.flush_trader(owner) == 1
        assert writer.last_heartbeat == 0
        assert manager.traders() == []
    writer.heartbeat(pd.Timestamp(1))
    writer.flush()
    assert writer.last_heartbeat == 0
    assert manager.traders() == []
