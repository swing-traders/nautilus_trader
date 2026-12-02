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

import asyncio
import socket
import subprocess
import sys
from unittest.mock import patch

import msgspec
import pytest

from nautilus_trader.cache.cache import Cache
from nautilus_trader.cache.database import CacheDatabaseAdapter
from nautilus_trader.config import CacheConfig
from nautilus_trader.config import DatabaseConfig
from nautilus_trader.config import LoggingConfig
from nautilus_trader.config import TradingNodeConfig
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.live.node import TradingNode
from nautilus_trader.model.identifiers import TraderId
from nautilus_trader.serialization.serializer import MsgSpecSerializer
from nautilus_trader.test_kit.functions import eventually


def command(*parts):
    """
    Issue a fixture command whose reply is a simple string or integer.
    """
    encoded = [part if isinstance(part, bytes) else str(part).encode() for part in parts]
    request = f"*{len(encoded)}\r\n".encode()
    for part in encoded:
        request += f"${len(part)}\r\n".encode() + part + b"\r\n"
    with socket.create_connection(("127.0.0.1", 6379), timeout=5) as connection:
        connection.sendall(request)
        with connection.makefile("rb") as response:
            reply = response.readline()
    assert reply[:1] in (b"+", b":"), reply
    return reply[1:-2]


@pytest.fixture
def adapters():
    created = []

    def create(*, trader_id=None, **config):
        adapter = CacheDatabaseAdapter(
            trader_id=trader_id or TraderId(f"general-{UUID4()}"),
            instance_id=UUID4(),
            serializer=MsgSpecSerializer(encoding=msgspec.msgpack),
            config=CacheConfig(database=DatabaseConfig(), **config),
        )
        created.append(adapter)
        return adapter

    yield create

    for adapter in created:
        adapter.close()
        keys = adapter.keys()
        for key in keys:
            command("DEL", key)


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [b"", b"\x00\xff\r\n\x80binary"])
async def test_general_read_preserves_absence_empty_and_binary(adapters, value):
    adapter = adapters()
    assert adapter.load_general("positions:ledger") is None
    adapter.add("positions:ledger", value)
    await eventually(lambda: adapter.load_general("positions:ledger") == value)
    assert adapter.load_general("positions:ledger") == value
    assert adapter.load_general("missing") is None


def test_general_read_raises_on_wrong_type(adapters):
    adapter = adapters()
    adapter.add("marker", b"marker")
    adapter.close()
    full_key = adapter.keys("general:marker")[0].removesuffix("marker") + "wrong-type"
    assert command("LPUSH", full_key, b"value") == b"1"
    with pytest.raises(RuntimeError, match="WRONGTYPE"):
        adapter.load_general("wrong-type")
    assert adapter.load_general("absent") is None
    assert adapter.load_general("marker") == b"marker"


@pytest.mark.asyncio
async def test_general_keys_are_local_and_global_scan_is_unprefixed(adapters):
    token = str(UUID4())
    first = adapters(trader_id=TraderId(f"desk:alpha-{token}"))
    second = adapters(trader_id=TraderId(f"desk:beta-{token}"))
    first.add("positions:ledger", b"first")
    second.add("positions:ledger", b"second")
    await eventually(lambda: first.load_general("positions:ledger") == b"first")
    await eventually(lambda: second.load_general("positions:ledger") == b"second")
    first_key = f"trader-desk:alpha-{token}:general:positions:ledger"
    second_key = f"trader-desk:beta-{token}:general:positions:ledger"
    assert first.keys() == [first_key]
    assert second.keys() == [second_key]
    assert set(first.keys_all(f"trader-desk:*{token}:general:*")) == {first_key, second_key}
    assert first.keys(f"trader-desk:*{token}:general:*") == []
    assert first.load_general(first_key) is None
    assert first.delete_general("positions:ledger") == 1
    assert second.load_general("positions:ledger") == b"second"


def test_general_delete_acknowledges_and_preserves_other_keys(adapters):
    adapter = adapters(buffer_interval_ms=1000)
    adapter.add("positions:ledger", b"before")
    adapter.add("other", b"keep")
    assert adapter.delete_general("positions:ledger") == 1
    assert adapter.load_general("positions:ledger") is None
    assert adapter.load_general("other") == b"keep"
    assert adapter.delete_general("positions:ledger") == 0
    adapter.add("positions:ledger", b"after")
    adapter.close()
    assert adapter.load_general("positions:ledger") == b"after"
    assert adapter.load_general("other") == b"keep"


def test_general_delete_propagates_terminal_failure(adapters):
    adapter = adapters()
    adapter.add("keep", b"value")
    adapter.close()
    user = f"general-{UUID4()}"
    trader_id = TraderId(f"denied-{UUID4()}")
    full_key = f"trader-{trader_id}:general:keep"
    command("SET", full_key, b"denied-value")
    command("ACL", "SETUSER", user, "on", ">password", "~*", "+@all", "-del")
    denied = None
    try:
        denied = CacheDatabaseAdapter(
            trader_id,
            UUID4(),
            MsgSpecSerializer(encoding=msgspec.msgpack),
            CacheConfig(database=DatabaseConfig(username=user, password="password")),
        )
        with pytest.raises(RuntimeError, match=r"NOPERM|permission"):
            denied.delete_general("keep")
        assert denied.load_general("keep") == b"denied-value"
        assert adapter.load_general("keep") == b"value"
    finally:
        if denied is not None:
            denied.close()
        command("ACL", "DELUSER", user)
        command("DEL", full_key)


def test_general_read_connection_failure_is_not_absence(adapters):
    adapter = adapters()
    adapter.close()
    user = f"general-{UUID4()}"
    command("ACL", "SETUSER", user, "on", ">password", "~*", "+@all")
    reader = None
    try:
        reader = CacheDatabaseAdapter(
            TraderId(f"reader-{UUID4()}"),
            UUID4(),
            MsgSpecSerializer(encoding=msgspec.msgpack),
            CacheConfig(
                database=DatabaseConfig(
                    username=user,
                    password="password",
                    number_of_retries=0,
                    connection_timeout=1,
                    response_timeout=1,
                ),
            ),
        )
        assert reader.load_general("absent") is None
        assert reader.delete_general("absent") == 0
        command("ACL", "SETUSER", user, "off")
        command("CLIENT", "KILL", "USER", user)
        with pytest.raises(RuntimeError):
            reader.load_general("absent")
    finally:
        if reader is not None:
            reader.close()
        command("ACL", "DELUSER", user)


def test_cache_database_returns_configured_identity_and_is_read_only(adapters):
    adapter = adapters()
    cache = Cache(database=adapter)
    assert cache.database is adapter
    assert Cache().database is None
    with pytest.raises(AttributeError):
        cache.database = None


def test_cache_import_exposes_database_without_a_facade_import_cycle():
    subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            "from nautilus_trader.cache.cache import Cache; assert Cache().database is None",
        ],
        check=True,
        capture_output=True,
        timeout=10,
    )


def test_built_kernel_exposes_its_existing_database():
    created = []

    def create(*args, **kwargs):
        adapter = CacheDatabaseAdapter(*args, **kwargs)
        created.append(adapter)
        return adapter

    loop = asyncio.new_event_loop()
    with patch("nautilus_trader.system.kernel.CacheDatabaseAdapter", side_effect=create):
        node = TradingNode(
            config=TradingNodeConfig(
                trader_id=TraderId(f"kernel-{UUID4()}"),
                cache=CacheConfig(database=DatabaseConfig()),
                logging=LoggingConfig(bypass_logging=True),
            ),
            loop=loop,
        )
    try:
        node.build()
        assert len(created) == 1
        assert node.kernel.cache.database is created[0]
        assert node.kernel.cache.database is node.kernel.cache.database
    finally:
        node.dispose()
        loop.close()


def test_constructor_keeps_config_optional_and_rejects_extra_mode():
    trader_id = TraderId(f"defaults-{UUID4()}")
    full_key = f"trader-{trader_id}:general:existing"
    command("SET", full_key, b"preserved")
    adapter = CacheDatabaseAdapter(
        trader_id,
        UUID4(),
        MsgSpecSerializer(encoding=msgspec.msgpack),
    )
    try:
        assert adapter.load_general("absent") is None
        assert adapter.load_general("existing") == b"preserved"
        assert adapter.keys() == [full_key]
        adapter.add("queued", b"writable")
        adapter.close()
        assert adapter.load_general("queued") == b"writable"
    finally:
        adapter.close()
        command("DEL", full_key, f"trader-{trader_id}:general:queued")
    with pytest.raises(TypeError):
        CacheDatabaseAdapter(
            TraderId(f"defaults-{UUID4()}"),
            UUID4(),
            MsgSpecSerializer(encoding=msgspec.msgpack),
            read_only=True,
        )
