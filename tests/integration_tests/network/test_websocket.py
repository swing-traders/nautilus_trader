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
import base64
import hashlib
import socket
import sys
from contextlib import asynccontextmanager

import msgspec
import pytest
from aiohttp.test_utils import TestServer

from nautilus_trader.core.nautilus_pyo3 import WebSocketClient
from nautilus_trader.core.nautilus_pyo3 import WebSocketClientError
from nautilus_trader.core.nautilus_pyo3 import WebSocketConfig
from nautilus_trader.test_kit.functions import eventually


pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="Run socket tests on Linux only")


def _server_url(server: TestServer) -> str:
    return f"ws://{server.host}:{server.port}/ws"


def test_websocket_config_accepts_proxy_url():
    # Pin the pyo3 binding signature: a regression that drops the kwarg from
    # the Rust constructor would surface here as a TypeError.
    config = WebSocketConfig(
        url="ws://example.invalid/ws",
        headers=[],
        proxy_url="http://127.0.0.1:9999",
    )
    assert config is not None


def test_websocket_config_proxy_url_omitted():
    # Default path: no proxy specified, the kwarg falls back to None.
    config = WebSocketConfig(url="ws://example.invalid/ws", headers=[])
    assert config is not None


@pytest.mark.asyncio
async def test_connect_and_disconnect(websocket_server):
    # Arrange
    store = []
    loop = asyncio.get_running_loop()
    config = WebSocketConfig(_server_url(websocket_server), [])
    client = await WebSocketClient.connect(loop, config, store.append)

    # Act, Assert
    await eventually(lambda: client.is_active())
    await client.disconnect()
    await eventually(lambda: not client.is_active())


@pytest.mark.asyncio
async def test_client_send_recv(websocket_server):
    # Arrange
    store = []
    loop = asyncio.get_running_loop()
    config = WebSocketConfig(_server_url(websocket_server), [])
    client = await WebSocketClient.connect(loop, config, store.append)
    await eventually(lambda: client.is_active())

    # Act
    num_messages = 3
    for _ in range(num_messages):
        await client.send(b"Hello")
    await asyncio.sleep(0.1)
    await client.disconnect()

    await eventually(lambda: store == [b"connected"] + [b"Hello-response"] * 3)
    await client.disconnect()
    await eventually(lambda: not client.is_active())


@pytest.mark.asyncio
async def test_client_send_recv_json(websocket_server):
    # Arrange
    store = []
    loop = asyncio.get_running_loop()
    config = WebSocketConfig(_server_url(websocket_server), [])
    client = await WebSocketClient.connect(loop, config, store.append)
    await eventually(lambda: client.is_active())

    # Act
    num_messages = 3
    for _ in range(num_messages):
        await client.send(msgspec.json.encode({"method": "SUBSCRIBE"}))
    await asyncio.sleep(0.3)
    await client.disconnect()

    expected = [b"connected"] + [b'{"method":"SUBSCRIBE"}-response'] * 3
    assert store == expected
    await client.disconnect()
    await eventually(lambda: not client.is_active())


@pytest.mark.asyncio
async def test_reconnect_after_close(websocket_server):
    # Arrange
    store = []
    loop = asyncio.get_running_loop()
    config = WebSocketConfig(_server_url(websocket_server), [])
    client = await WebSocketClient.connect(loop, config, store.append)
    await eventually(lambda: client.is_active())

    # Act
    await client.send(b"close")

    # Assert
    await eventually(lambda: store == [b"connected"] * 2)
    await client.disconnect()


@pytest.mark.asyncio
async def test_exponential_backoff(websocket_server):
    # Arrange
    store = []
    loop = asyncio.get_running_loop()
    config = WebSocketConfig(_server_url(websocket_server), [])
    client = await WebSocketClient.connect(loop, config, store.append)
    await eventually(lambda: client.is_active())

    # Act
    await client.send(b"close")
    await eventually(lambda: len([msg for msg in store if msg == b"connected"]) == 2)

    # Assert
    assert len([msg for msg in store if msg == b"connected"]) == 2  # Initial + 1 reconnect
    await client.disconnect()


@pytest.mark.asyncio
async def test_send_pong_returns_silently_when_disconnected(websocket_server):
    # py_send_pong must not raise when ConnectionMode is no longer Active.
    # The controller's liveness watchdog owns reconnect; the caller cannot act.
    store: list[bytes] = []
    loop = asyncio.get_running_loop()
    config = WebSocketConfig(_server_url(websocket_server), [])
    client = await WebSocketClient.connect(loop, config, store.append)
    await eventually(lambda: client.is_active())

    await client.disconnect()
    await eventually(lambda: client.is_closed())

    # Must resolve without raising; py_send_pong now silently drops when
    # the connection is no longer active.
    await client.send_pong(b"x")


@pytest.mark.asyncio
async def test_send_raises_websocket_client_error_when_disconnected(websocket_server):
    store: list[bytes] = []
    loop = asyncio.get_running_loop()
    config = WebSocketConfig(_server_url(websocket_server), [])
    client = await WebSocketClient.connect(loop, config, store.append)
    await eventually(lambda: client.is_active())

    await client.disconnect()
    await eventually(lambda: client.is_closed())

    with pytest.raises(WebSocketClientError):
        await client.send(b"x")


@pytest.mark.asyncio
async def test_send_text_raises_websocket_client_error_when_disconnected(websocket_server):
    store: list[bytes] = []
    loop = asyncio.get_running_loop()
    config = WebSocketConfig(_server_url(websocket_server), [])
    client = await WebSocketClient.connect(loop, config, store.append)
    await eventually(lambda: client.is_active())

    await client.disconnect()
    await eventually(lambda: client.is_closed())

    with pytest.raises(WebSocketClientError):
        await client.send_text(b"x")


@pytest.mark.asyncio
async def test_websocket_headers(websocket_server):
    # Arrange
    store = []
    loop = asyncio.get_running_loop()
    headers = [("X-Test-Header", "test-value")]
    config = WebSocketConfig(_server_url(websocket_server), headers)
    client = await WebSocketClient.connect(loop, config, store.append)

    # Act
    await eventually(lambda: client.is_active())
    await client.send(b"Hello")
    await asyncio.sleep(0.1)

    # Assert
    assert store == [b"connected", b"Hello-response"]
    await client.disconnect()


async def _read_frame_header(reader):
    header = await reader.readexactly(2)
    length = header[1] & 127
    if length == 126:
        length = int.from_bytes(await reader.readexactly(2), "big")
    elif length == 127:
        length = int.from_bytes(await reader.readexactly(8), "big")
    return header[0] & 15, length, await reader.readexactly(4)


@asynccontextmanager
async def _send_once_peer(first_write=None):
    received = asyncio.Queue()
    first_byte = asyncio.Event()
    release_write = asyncio.Event()
    allow_reconnect = asyncio.Event()
    allow_reconnect.set()
    connections = []

    async def handle(reader, writer):
        connection = len(connections)
        connections.append(writer)
        writer.get_extra_info("socket").setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        request = await reader.readuntil(b"\r\n\r\n")
        key = next(
            line.split(b":", 1)[1].strip()
            for line in request.split(b"\r\n")
            if line.lower().startswith(b"sec-websocket-key:")
        )
        accept = base64.b64encode(
            hashlib.sha1(
                key + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11",
                usedforsecurity=False,
            ).digest(),
        )
        if connection:
            await allow_reconnect.wait()
        writer.write(
            b"HTTP/1.1 101 Switching Protocols\r\n"
            b"Upgrade: websocket\r\nConnection: Upgrade\r\n"
            b"Sec-WebSocket-Accept: " + accept + b"\r\n\r\n",
        )
        await writer.drain()

        while True:
            opcode, length, mask = await _read_frame_header(reader)
            if connection == 0 and first_write is not None and opcode == 2:
                await reader.readexactly(1)
                first_byte.set()
                if first_write == "stall":
                    writer.transport.pause_reading()
                    await release_write.wait()
                writer.transport.abort()
                return
            payload = await reader.readexactly(length)
            payload = bytes(value ^ mask[index % 4] for index, value in enumerate(payload))
            if opcode == 8:
                writer.close()
                return
            await received.put((connection, payload))
            if payload == b"close":
                writer.transport.abort()
                return

    tasks = []
    async with asyncio.TaskGroup() as group:
        server = await asyncio.start_server(
            lambda reader, writer: tasks.append(group.create_task(handle(reader, writer))),
            "127.0.0.1",
            0,
            limit=1024,
        )
        try:
            async with server:
                yield (
                    f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}",
                    received,
                    first_byte,
                    release_write,
                    allow_reconnect,
                )
        finally:
            for task in tasks:
                task.cancel()
            for writer in connections:
                writer.transport.abort()


@pytest.mark.asyncio
async def test_connection_epoch_is_installed_before_reconnect_callback():
    loop = asyncio.get_running_loop()
    epochs = asyncio.Queue()
    async with _send_once_peer() as (url, received, _, _, _):
        client = await WebSocketClient.connect(
            loop,
            WebSocketConfig(url, []),
            lambda data: None,
            post_reconnection=lambda: loop.call_soon_threadsafe(
                epochs.put_nowait,
                client.connection_epoch(),
            ),
        )
        try:
            epoch = client.connection_epoch()
            await client.send_on_connection(b"close", epoch)
            assert await asyncio.wait_for(received.get(), 2) == (0, b"close")
            next_epoch = await asyncio.wait_for(epochs.get(), 5)
            assert next_epoch == epoch + 1
            assert client.connection_epoch() == next_epoch
            await client.send_on_connection(b"new connection", next_epoch)
            assert await asyncio.wait_for(received.get(), 2) == (1, b"new connection")
        finally:
            await client.disconnect()


@pytest.mark.asyncio
async def test_send_on_connection_rejects_stale_epoch_without_writing():
    loop = asyncio.get_running_loop()
    reconnected = asyncio.Event()
    async with _send_once_peer() as (url, received, _, _, _):
        client = await WebSocketClient.connect(
            loop,
            WebSocketConfig(url, []),
            lambda data: None,
            post_reconnection=lambda: loop.call_soon_threadsafe(reconnected.set),
        )
        try:
            epoch = client.connection_epoch()
            await client.send_on_connection(b"close", epoch)
            assert await asyncio.wait_for(received.get(), 2) == (0, b"close")
            await asyncio.wait_for(reconnected.wait(), 5)
            start = loop.time()
            with pytest.raises(WebSocketClientError) as error:
                await client.send_on_connection(b"stale", epoch)
            assert loop.time() - start < 0.05
            assert error.value.kind == "connection changed"
            for barrier in (b"barrier-1", b"barrier-2"):
                await client.send_on_connection(barrier, client.connection_epoch())
                assert await asyncio.wait_for(received.get(), 2) == (1, barrier)
            assert received.empty()
        finally:
            await client.disconnect()


@pytest.mark.asyncio
async def test_send_on_connection_rejects_reconnecting_without_replay():
    loop = asyncio.get_running_loop()
    reconnected = asyncio.Event()
    async with _send_once_peer() as (url, received, _, _, allow_reconnect):
        allow_reconnect.clear()
        client = await WebSocketClient.connect(
            loop,
            WebSocketConfig(url, []),
            lambda data: None,
            post_reconnection=lambda: loop.call_soon_threadsafe(reconnected.set),
        )
        try:
            epoch = client.connection_epoch()
            await client.send_on_connection(b"close", epoch)
            assert await asyncio.wait_for(received.get(), 2) == (0, b"close")
            await eventually(client.is_reconnecting)
            start = loop.time()
            with pytest.raises(WebSocketClientError) as error:
                await client.send_on_connection(b"unsent", epoch)
            assert loop.time() - start < 0.05
            assert error.value.kind == "not active"
            allow_reconnect.set()
            await asyncio.wait_for(reconnected.wait(), 5)
            for barrier in (b"barrier-1", b"barrier-2"):
                await client.send_on_connection(barrier, client.connection_epoch())
                assert await asyncio.wait_for(received.get(), 2) == (1, barrier)
            assert received.empty()
        finally:
            allow_reconnect.set()
            await client.disconnect()


@pytest.mark.asyncio
async def test_send_on_connection_rejects_closed_client(websocket_server):
    loop = asyncio.get_running_loop()
    client = await WebSocketClient.connect(
        loop,
        WebSocketConfig(_server_url(websocket_server), []),
        lambda data: None,
    )
    await client.disconnect()
    start = loop.time()
    with pytest.raises(WebSocketClientError) as error:
        await client.send_on_connection(b"unsent", client.connection_epoch())
    assert loop.time() - start < 0.05
    assert error.value.kind == "not active"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("first_write", "expected_kind"),
    [("drop", "write failed"), ("stall", "write timed out")],
)
async def test_send_on_connection_admitted_failure_is_unknown_and_never_replayed(
    first_write,
    expected_kind,
):
    loop = asyncio.get_running_loop()
    reconnected = asyncio.Event()
    async with _send_once_peer(first_write) as (url, received, first_byte, release_write, _):
        client = await WebSocketClient.connect(
            loop,
            WebSocketConfig(url, []),
            lambda data: None,
            post_reconnection=lambda: loop.call_soon_threadsafe(reconnected.set),
        )
        try:
            epoch = client.connection_epoch()
            # Larger than the socket buffers so receipt of the prefix precedes send completion.
            payload = b"x" * (32 * 1024 * 1024)
            start = loop.time()
            sending = asyncio.ensure_future(client.send_on_connection(payload, epoch))
            await asyncio.wait_for(first_byte.wait(), 3)
            with pytest.raises(WebSocketClientError) as error:
                await asyncio.wait_for(sending, 7)
            assert error.value.kind == expected_kind
            if first_write == "stall":
                assert 5 <= loop.time() - start < 7
            release_write.set()
            await asyncio.wait_for(reconnected.wait(), 10)
            for barrier in (b"barrier-1", b"barrier-2"):
                await client.send_on_connection(barrier, client.connection_epoch())
                assert await asyncio.wait_for(received.get(), 2) == (1, barrier)
            assert received.empty()
        finally:
            release_write.set()
            await client.disconnect()
