# Copyright 2023-2026 Aerospike, Inc.
#
# Portions may be licensed to Aerospike, Inc. under one or more contributor
# license agreements WHICH ARE COMPATIBLE WITH THE APACHE LICENSE, VERSION 2.0.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not
# use this file except in compliance with the License. You may obtain a copy of
# the License at http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations under
# the License.

"""Seed discovery and address translation against a live cluster.

The seed provider tests need the server at ``AEROSPIKE_HOST``. The
translator tests need a cluster of two or more nodes, the one the
``AEROSPIKE_SC_*`` settings name, and skip otherwise: a translator only
rewrites the addresses nodes advertise for their peers. They connect over
the standard address lists, which a containerized cluster fills with
addresses the client cannot reach, so only a translation reaches the peers.
"""

import asyncio
import os
import socket
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
import pytest_asyncio

from aerospike_native import (
    AwsCredentials,
    AwsEc2TagSeedCandidateProvider,
    ClientPolicy,
    DiscoveryExecutionMode,
    Host,
    PortMapAddressTranslator,
    ResultCode,
    SeedCandidateProvider,
    SeedMergePolicy,
    StaticMapAddressTranslator,
    StaticSeedCandidateProvider,
    TranslationMissMode,
    new_client,
    new_client_blocking,
)
from aerospike_native.exceptions import ClientError
from fixtures import sc_client_policy, sc_host


def _seed() -> Host:
    name, port = os.environ.get("AEROSPIKE_HOST", "localhost:3000").rsplit(":", 1)
    return Host(name, int(port))


def _policy() -> ClientPolicy:
    cp = ClientPolicy()
    cp.use_services_alternate = True
    return cp


def _periodic_policy(provider: SeedCandidateProvider) -> ClientPolicy:
    cp = _policy()
    cp.tend_interval = 250
    cp.discovery_refresh_interval = 250
    cp.seed_candidate_provider = provider
    return cp


_UNREACHABLE = Host("127.0.0.1", 1)


class RecordingProvider(SeedCandidateProvider):
    """Returns the test seed, recording each refresh and each close.

    ``first_delay`` and ``first_seed`` apply to the refresh at client
    construction, ``refresh_delay`` to every later one.
    """

    def __init__(self, periodic=False, refresh_delay=0.0, seed=None, first_delay=0.0, first_seed=None):
        self.periodic = periodic
        self.refresh_delay = refresh_delay
        self.first_delay = first_delay
        self.seed = seed or _seed()
        self.first_seed = first_seed or self.seed
        self.refreshes = []
        self.returned = []
        self.closes = []

    def refresh_seed_candidates(self, ctx):
        self.refreshes.append((ctx, threading.get_native_id(), time.monotonic()))
        first = len(self.refreshes) == 1
        time.sleep(self.first_delay if first else self.refresh_delay)
        self.returned.append(time.monotonic())
        return [self.first_seed if first else self.seed]

    def needs_periodic_refresh(self):
        return self.periodic

    def close(self):
        self.closes.append(time.monotonic())


@pytest.fixture(params=["async", "blocking"])
def connect(request):
    """Connects on the async or the blocking runtime. Returns the client and a coroutine function closing it."""

    async def _connect(policy, hosts):
        if request.param == "async":
            client = await new_client(policy, hosts)
            return client, client.close
        client = await asyncio.to_thread(new_client_blocking, policy, hosts)

        async def close():
            await asyncio.to_thread(client.close_blocking)

        return client, close

    return _connect


async def _wait_until(condition, what, timeout=5.0):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, what
        await asyncio.sleep(0.05)


class TestSeedCandidateProvider:
    """A provider's seeds are the ones the client connects through."""

    async def test_discovered_seeds_replace_unreachable_static_seeds(self):
        cp = _policy()
        cp.seed_candidate_provider = StaticSeedCandidateProvider([_seed()])
        cp.discovery_merge_policy = SeedMergePolicy.DISCOVERY_ONLY
        client = await new_client(cp, [Host("127.0.0.1", 1)])
        try:
            assert client.is_connected()
        finally:
            await client.close()

    async def test_provider_supplies_every_seed(self):
        cp = _policy()
        cp.seed_candidate_provider = StaticSeedCandidateProvider([_seed()])
        client = await new_client(cp, [])
        try:
            assert client.is_connected()
        finally:
            await client.close()


class TestPythonSeedCandidateProvider:
    """A SeedCandidateProvider subclass is refreshed off the tend task and closed with the client."""

    async def test_provider_supplies_the_seeds_and_is_closed_once(self):
        provider = RecordingProvider()
        cp = _policy()
        cp.seed_candidate_provider = provider
        cp.discovery_merge_policy = SeedMergePolicy.DISCOVERY_ONLY
        client = await new_client(cp, [_UNREACHABLE])
        try:
            assert client.is_connected()
        finally:
            await client.close()
        [(ctx, _, _)] = provider.refreshes
        assert ctx.tend_iteration == 0
        assert ctx.configured_seeds == [_UNREACHABLE]
        assert len(provider.closes) == 1

    async def test_provider_may_return_host_shaped_objects(self):
        class SeedAddress:
            def __init__(self, name, port):
                self.name = name
                self.port = port

        seed = _seed()
        provider = RecordingProvider(seed=SeedAddress(seed.name, seed.port))
        cp = _policy()
        cp.seed_candidate_provider = provider
        client = await new_client(cp, [])
        try:
            assert client.is_connected()
        finally:
            await client.close()

    async def test_periodic_provider_is_refreshed_until_close(self, connect):
        provider = RecordingProvider(periodic=True)
        _, close = await connect(_periodic_policy(provider), [])
        try:
            await asyncio.sleep(1.5)
        finally:
            await close()
        refreshed = len(provider.refreshes)
        await asyncio.sleep(0.6)
        assert len(provider.refreshes) == refreshed
        periodic = provider.refreshes[1:]
        assert len(periodic) >= 2
        tend_iterations = [ctx.tend_iteration for ctx, _, _ in periodic]
        assert tend_iterations[0] > 0
        assert tend_iterations == sorted(tend_iterations)
        assert all(thread != threading.get_native_id() for _, thread, _ in periodic)
        assert len(provider.closes) == 1

    async def test_non_periodic_provider_leaves_no_thread(self):
        """A provider that needs no periodic refresh is refreshed once and leaves no thread behind."""
        if not os.path.isdir("/proc/self/task"):
            pytest.skip("listing the process's threads needs /proc/self/task")

        def threads():
            """Thread ID to name; the kernel truncates names to 15 characters."""
            names = {}
            for tid in os.listdir("/proc/self/task"):
                try:
                    with open(f"/proc/self/task/{tid}/comm") as comm:
                        names[tid] = comm.read().strip()
                except OSError:
                    continue
            return names

        # Resolving the seed here keeps the client's own lookups, which run on
        # the runtime's blocking pool, from adding a thread.
        seed = _seed()
        seed = Host(socket.gethostbyname(seed.name), seed.port)

        # A first client starts the runtime's own threads before the snapshot.
        warm_up = _policy()
        warm_up.seed_candidate_provider = StaticSeedCandidateProvider([seed])
        warm_up.discovery_merge_policy = SeedMergePolicy.DISCOVERY_ONLY
        client = await new_client(warm_up, [_UNREACHABLE])
        await client.close()
        before = threads()

        provider = RecordingProvider(periodic=False, seed=seed)
        cp = _policy()
        cp.seed_candidate_provider = provider
        cp.discovery_merge_policy = SeedMergePolicy.DISCOVERY_ONLY
        client = await new_client(cp, [_UNREACHABLE])
        try:
            await asyncio.sleep(1.5)
            connected = threads()
        finally:
            await client.close()

        added = {tid: name for tid, name in connected.items() if tid not in before}
        assert not added, f"the client added threads: {added}"
        assert not [name for name in connected.values() if name.startswith("aerospike-seed")]
        assert len(provider.refreshes) == 1
        assert len(provider.closes) == 1

    async def test_close_waits_for_a_refresh_in_progress(self, connect):
        provider = RecordingProvider(periodic=True, refresh_delay=1.0)
        _, close = await connect(_periodic_policy(provider), [])
        try:
            await _wait_until(lambda: len(provider.refreshes) >= 2, "no periodic refresh started")
        finally:
            await close()
        [closed_at] = provider.closes
        refresh_started = provider.refreshes[-1][2]
        assert closed_at >= refresh_started + provider.refresh_delay
        assert len(provider.refreshes) == 2

    async def test_late_periodic_refresh_is_used(self, connect):
        """A periodic refresh that outlasts the refresh timeout still supplies the seeds.

        Only the first refresh is on time, and its seed is unreachable.
        """
        provider = RecordingProvider(periodic=True, refresh_delay=0.6, first_seed=_UNREACHABLE)
        cp = _periodic_policy(provider)
        cp.discovery_refresh_timeout = 100
        cp.discovery_merge_policy = SeedMergePolicy.DISCOVERY_ONLY
        cp.fail_if_not_connected = False
        client, close = await connect(cp, [])
        try:
            await _wait_until(client.is_connected, "the late refresh's seed was not used")
        finally:
            await close()

    async def test_losing_every_node_refreshes_ahead_of_the_interval(self, connect):
        provider = RecordingProvider(periodic=True, first_seed=_UNREACHABLE)
        cp = _periodic_policy(provider)
        cp.discovery_refresh_interval = 60_000
        cp.discovery_merge_policy = SeedMergePolicy.DISCOVERY_ONLY
        cp.fail_if_not_connected = False
        client, close = await connect(cp, [])
        try:
            await _wait_until(client.is_connected, "no refresh ran ahead of the interval")
        finally:
            await close()
        assert len(provider.refreshes) == 2

    @pytest.mark.parametrize("periodic", [True, False], ids=["periodic", "once"])
    async def test_construction_waits_no_longer_than_the_refresh_timeout(self, connect, periodic):
        """The constructor falls back to its own seeds, and the close does not wait out the refresh."""
        provider = RecordingProvider(periodic=periodic, first_delay=2.0, refresh_delay=0.0)
        cp = _periodic_policy(provider)
        cp.discovery_refresh_timeout = 300
        started = time.monotonic()
        client, close = await connect(cp, [_seed()])
        try:
            assert time.monotonic() - started < 1.5
            assert client.is_connected()
        finally:
            await close()
        assert time.monotonic() - started < 1.5
        assert not provider.closes
        await _wait_until(lambda: provider.closes, "the provider was not closed")
        [closed_at] = provider.closes
        assert closed_at >= provider.returned[0]
        assert len(provider.refreshes) == 1

    async def test_slow_single_refresh_with_no_seed_left_fails_construction(self, connect):
        provider = RecordingProvider(first_delay=1.0)
        cp = _policy()
        cp.seed_candidate_provider = provider
        cp.discovery_refresh_timeout = 200
        started = time.monotonic()
        with pytest.raises(ClientError, match="First refresh did not complete within the discovery refresh timeout 200ms") as exc_info:
            await connect(cp, [])
        assert time.monotonic() - started < 0.9
        assert exc_info.value.result_code == ResultCode.SEED_DISCOVERY_FAILED

    async def test_provider_called_once_is_accepted_in_tend_mode(self, connect):
        provider = RecordingProvider()
        cp = _policy()
        cp.seed_candidate_provider = provider
        cp.discovery_execution_mode = DiscoveryExecutionMode.TEND
        cp.discovery_merge_policy = SeedMergePolicy.DISCOVERY_ONLY
        client, close = await connect(cp, [_UNREACHABLE])
        try:
            assert client.is_connected()
        finally:
            await close()
        assert len(provider.refreshes) == 1


@pytest.fixture
def ec2_endpoint():
    """A local EC2 endpoint answering DescribeInstances with one instance at the test seed's address.

    Yields the endpoint URL and the requests it received, as
    ``(Authorization header, form body)`` pairs.
    """
    seed = _seed()
    body = (
        '<DescribeInstancesResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/">'
        "<requestId>r-1</requestId><reservationSet><item><instancesSet><item>"
        f"<instanceId>i-0123</instanceId><privateIpAddress>{seed.name}</privateIpAddress>"
        "</item></instancesSet></item></reservationSet></DescribeInstancesResponse>"
    ).encode()
    requests = []

    class DescribeInstances(BaseHTTPRequestHandler):
        def do_POST(self):
            form = self.rfile.read(int(self.headers["Content-Length"])).decode()
            requests.append((self.headers.get("Authorization", ""), form))
            self.send_response(200)
            self.send_header("Content-Type", "text/xml")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), DescribeInstances)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/", requests
    finally:
        server.shutdown()
        server.server_close()


class TestAwsEc2TagSeedCandidateProvider:
    """The provider's signed DescribeInstances answer supplies the seeds."""

    async def test_instances_found_by_tag_are_the_seeds(self, ec2_endpoint):
        endpoint, requests = ec2_endpoint
        hook_calls = []

        def credentials_hook():
            hook_calls.append(time.monotonic())
            expiry = datetime.now(timezone.utc) + timedelta(hours=1)
            return AwsCredentials("AKIAEXAMPLE", "secret", "session-token", expiry)

        cp = _policy()
        cp.seed_candidate_provider = AwsEc2TagSeedCandidateProvider(
            "us-east-1",
            {"tag:aerospike-cluster": ["prod-a"]},
            port=_seed().port,
            endpoint=endpoint,
            credentials_hook=credentials_hook,
        )
        client = await new_client(cp, [])
        try:
            assert client.is_connected()
        finally:
            await client.close()
        assert len(hook_calls) == 1
        [(authorization, form)] = requests
        assert authorization.startswith("AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/")
        assert "Filter.1.Name=tag%3Aaerospike-cluster&Filter.1.Value.1=prod-a" in form
        assert "Filter.2.Name=instance-state-name&Filter.2.Value.1=running" in form


@pytest_asyncio.fixture
async def node_addresses():
    """The seed and each node's reachable address, from a two-or-more node cluster."""
    host = sc_host()
    if not host:
        pytest.skip("AEROSPIKE_SC_HOST (or AEROSPIKE_HOST) is not set")
    try:
        client = await new_client(sc_client_policy(), host)
    except Exception as exc:
        pytest.skip(f"cannot connect to the cluster at {host!r}: {exc}")
    try:
        addresses = {node.name: node.address for node in client.nodes()}
    finally:
        await client.close()
    if len(addresses) < 2:
        pytest.skip(f"translation needs two or more nodes; the cluster at {host!r} has {len(addresses)}")
    return host, addresses


class TestAddressTranslator:
    """Peers are connected at the address the translator returns."""

    async def test_port_map_by_node_name_reaches_every_node(self, node_addresses):
        host, addresses = node_addresses
        cp = sc_client_policy()
        cp.use_services_alternate = False
        cp.address_translator = PortMapAddressTranslator(addresses)
        client = await new_client(cp, host)
        try:
            assert {node.name: node.address for node in client.nodes()} == addresses
        finally:
            await client.close()

    async def test_strict_miss_leaves_the_peers_out(self, node_addresses):
        host, addresses = node_addresses
        # Only the seed has a mapping: it is connected, its peers are not.
        seed = {name: address for name, address in addresses.items() if address == host}
        if not seed:
            pytest.skip(f"the seed {host!r} is not the address of a node")
        cp = sc_client_policy()
        cp.use_services_alternate = False
        cp.address_translator = PortMapAddressTranslator(seed)
        cp.translation_on_miss = TranslationMissMode.STRICT
        client = await new_client(cp, host)
        try:
            assert [node.name for node in client.nodes()] == list(seed)
        finally:
            await client.close()

    async def test_strict_miss_on_the_seed_fails_the_client(self, node_addresses):
        host, _ = node_addresses
        cp = sc_client_policy()
        cp.use_services_alternate = False
        cp.address_translator = StaticMapAddressTranslator({})
        cp.translation_on_miss = TranslationMissMode.STRICT
        with pytest.raises(ClientError) as exc_info:
            await new_client(cp, host)
        assert exc_info.value.result_code == ResultCode.TRANSLATION_MISS
