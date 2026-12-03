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

import pytest
from aiohttp import web

from nautilus_trader.common import SocketState
from nautilus_trader.core import nautilus_pyo3
from tests.integration_tests.adapters.websocket_server import local_websocket_server


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("factory", "options", "public_feed"),
    [
        pytest.param(
            nautilus_pyo3.BybitWebSocketClient.new_public,
            {"product_type": nautilus_pyo3.BybitProductType.SPOT},
            True,
            id="public",
        ),
        pytest.param(
            nautilus_pyo3.BybitWebSocketClient.new_private,
            {"api_key": "test-key", "api_secret": "test-secret"},
            False,
            id="private",
        ),
        pytest.param(
            nautilus_pyo3.BybitWebSocketClient.new_trade,
            {"api_key": "test-key", "api_secret": "test-secret"},
            False,
            id="trade",
        ),
    ],
)
async def test_rust_bridge_emits_reconnect_only_for_public_feed(factory, options, public_feed):
    connections = asyncio.Queue()
    probes = asyncio.Queue()
    received = []
    connection_count = 0

    async def serve(request):
        nonlocal connection_count
        connection_count += 1
        probe = {
            "success": False,
            "ret_code": 10001,
            "ret_msg": f"probe-{connection_count}",
        }
        websocket = web.WebSocketResponse()
        await websocket.prepare(request)
        connections.put_nowait(websocket)
        if public_feed:
            await websocket.send_json(probe)
        async for message in websocket:
            payload = message.json()
            if payload["op"] == "auth":
                await websocket.send_json({"op": "auth", "success": True, "ret_code": 0})
                await websocket.send_json(probe)
        return websocket

    def receive(message):
        received.append(message)
        if isinstance(message, nautilus_pyo3.BybitWebSocketError):
            probes.put_nowait(message.message)

    async with local_websocket_server(serve) as url:
        client = factory(
            environment=nautilus_pyo3.BybitEnvironment.TESTNET,
            url=url,
            **options,
        )
        try:
            await asyncio.wait_for(
                client.connect(loop_=asyncio.get_running_loop(), callback=receive),
                timeout=10,
            )
            for generation in range(3):
                websocket = await asyncio.wait_for(connections.get(), timeout=10)
                assert await asyncio.wait_for(probes.get(), timeout=10) == f"probe-{generation + 1}"
                reconnects = [message for message in received if isinstance(message, SocketState)]
                expected_count = generation if public_feed else 0
                assert reconnects == [SocketState.CONNECTED] * expected_count
                if generation < 2:
                    await websocket.close()
        finally:
            await asyncio.wait_for(client.close(), timeout=10)
