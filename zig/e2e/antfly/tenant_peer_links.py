# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Interrupt only the private test cluster's consensus sockets."""

import asyncio
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import AsyncExitStack, contextmanager
from functools import partial


class _PeerLinks:
    def __init__(self):
        self.urls = {}
        self.connections = {}
        self.isolated = set()
        self.inbound_only = False
        self.rejected = set()
        self.delay = None
        self.delayed = 0

    def _blocked(self, edge):
        source, target = edge
        return target in self.isolated or (
            not self.inbound_only and source in self.isolated
        )

    async def _set_partition(self, nodes, inbound_only):
        blocked = {e for e in self.connections.values() if self._blocked(e)}
        self.isolated = set(nodes)
        self.inbound_only = inbound_only
        for writer, edge in self.connections.items():
            # Healing the ingress path must leave an outstanding pull
            # initiated by the recovering voter intact.
            if (edge in blocked) != self._blocked(edge):
                writer.transport.abort()

    def partition(self, *nodes, inbound_only=False):
        """Drop requests to the selected voters and, by default, from them."""
        asyncio.run_coroutine_threadsafe(
            self._set_partition(nodes, inbound_only), self.loop
        ).result(5)

    async def _forward(self, edge, port, reader, writer):
        self.connections[writer] = edge
        outgoing = None
        tasks = []

        async def copy(src, dst):
            while data := await src.read(65536):
                delay = self.delay
                if delay and src is reader and edge[1] == delay[0]:
                    self.delayed += 1
                    await asyncio.sleep(delay[1])
                dst.write(data)
                await dst.drain()

        try:
            if self._blocked(edge):
                # Drop bytes until the sender times out or the link heals.
                # An immediate close can trigger a loop of reconnects.
                while await reader.read(65536):
                    self.rejected.add(edge)
                return
            incoming, outgoing = await asyncio.open_connection("127.0.0.1", port)
            if writer.is_closing():
                return
            tasks = [
                asyncio.create_task(copy(reader, outgoing)),
                asyncio.create_task(copy(incoming, writer)),
            ]
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        except OSError:
            pass  # A voter can be restarting while its peers are sending.
        finally:
            del self.connections[writer]
            writer.close()
            if outgoing is not None:
                outgoing.close()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def serve(self, ports, ready, directed):
        self.loop = asyncio.get_running_loop()
        self.stop = asyncio.Event()
        async with AsyncExitStack() as stack:
            # Each metadata voter can use its own peer map. Data voters
            # advertise one URL each, shared by every source (slot zero).
            for source in range(1, len(ports) + 1) if directed else (0,):
                self.urls[source] = {}
                for target, port in enumerate(ports, 1):
                    if source == target:
                        continue
                    forward = partial(self._forward, (source, target), port)
                    listener = await stack.enter_async_context(
                        await asyncio.start_server(forward, "127.0.0.1", 0)
                    )
                    proxy_port = listener.sockets[0].getsockname()[1]
                    self.urls[source][str(target)] = f"http://127.0.0.1:{proxy_port}"
            ready.set_result(None)
            await self.stop.wait()


@contextmanager
def peer_links(ports, *, directed=True):
    links = _PeerLinks()
    ready = Future()
    with ThreadPoolExecutor(max_workers=1) as executor:
        server = executor.submit(asyncio.run, links.serve(ports, ready, directed))
        try:
            ready.result(10)
            yield links
        finally:
            if not server.done():
                links.loop.call_soon_threadsafe(links.stop.set)
            server.result()
