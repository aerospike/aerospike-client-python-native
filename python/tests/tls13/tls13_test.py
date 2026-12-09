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

"""TLS 1.3 beside TLS 1.2, against an Enterprise server whose ``protocols``
setting is chosen per run by ``python/tests/tls13/run_tls13.sh``. The server
asks every client for a certificate and has access control off. The run
arrives as environment variables:

- ``TLS13_SERVER``: the versions the server allows, ``TLSv1.3``, ``TLSv1.2``
  or ``TLSv1.2,+TLSv1.3``
- ``TLS13_DIR``: directory with ``ca.crt``, the client certificates
  ``client.crt`` / ``client.key`` and ``checker.crt`` / ``checker.key``, and
  ``blacklist.txt``, the server's ``cert-blacklist`` file
- ``TLS13_CLIENT_SERIAL``: serial number of ``client.crt``, in the hex form
  the blacklist takes
- ``TLS13_NAME``, ``TLS13_HOST``, ``TLS13_PORT``, ``TLS13_NAMESPACE``: tls
  name and address of the server

Without ``TLS13_SERVER`` the tests skip. The client cannot report the version
a connection negotiated, so the tests read it off the server: a load that
runs against a server allowing one version ran over that version.

``TestRejectedCertificate`` blacklists ``client.crt`` for the rest of the
server's life, so the script runs it last, on its own.
"""

import asyncio
import os
import re
import time

import pytest

from aerospike_native import (
    ClientPolicy,
    Key,
    MetricsPolicy,
    TlsConfig,
    WritePolicy,
    new_client,
)
from aerospike_native.exceptions import AerospikeError
from aerospike_native.exceptions import ConnectionError as AerospikeConnectionError

SERVER = os.environ.get("TLS13_SERVER", "")
SERVER_TLS12 = "TLSv1.2" in SERVER
SERVER_TLS13 = "TLSv1.3" in SERVER

pytestmark = pytest.mark.skipif(
    not SERVER,
    reason="TLS13_SERVER is not set. Run python/tests/tls13/run_tls13.sh, which starts the server.",
)

TIMEOUT_MS = 5000
# Workers of the burst that makes the client open connections.
BURST_WORKERS = 64
BURST_SECONDS = 5.0
# Longer than the burst: a write on a connection the server accepted is
# answered, however busy the refused handshakes keep the server, and does not
# end in a client timeout, which would be in doubt with good reason.
BURST_WRITE_TIMEOUT_MS = 15_000
# The least time between two writes of one worker of the burst.
BURST_PACE_SECONDS = 0.025
# How a TLS library words the refusal of a version.
PROTOCOL_ERROR = re.compile(r"protocol ?version|incompatible", re.IGNORECASE)


def _env(name):
    value = os.environ.get(name)
    assert value, f"{name} is not set"
    return value


def _seed():
    return f"{_env('TLS13_HOST')}:{_env('TLS13_NAME')}:{_env('TLS13_PORT')}"


def _key(name):
    return Key(_env("TLS13_NAMESPACE"), "tls13", name)


def _policy(certificate, protocols=None):
    directory = _env("TLS13_DIR")
    policy = ClientPolicy()
    policy.timeout = TIMEOUT_MS
    policy.tls_config = TlsConfig.with_client_auth(
        f"{directory}/ca.crt",
        f"{directory}/{certificate}.crt",
        f"{directory}/{certificate}.key",
        protocols=protocols,
    )
    return policy


async def _connect_and_load(tag, protocols=None, count=400):
    client = await new_client(_policy("client", protocols), _seed())
    try:
        for i in range(count):
            key = _key(f"{tag}-{i}")
            await client.put(key, {"v": i})
            record = await client.get(key)
            assert record.bins["v"] == i
    finally:
        await client.close()


class TestNegotiation:
    async def test_default_settings_use_the_version_the_server_picks(self):
        """Only the CA and the client certificate are set."""
        await _connect_and_load("default")

    @pytest.mark.parametrize(
        "protocols, allowed",
        [
            (["TLSv1.3"], SERVER_TLS13),
            (["TLSv1.2"], SERVER_TLS12),
            (["TLSv1.2", "TLSv1.3"], True),
        ],
        ids=["only13", "only12", "both"],
    )
    async def test_a_client_limited_to_one_version_connects_only_where_it_is_allowed(
        self, protocols, allowed,
    ):
        if allowed:
            await _connect_and_load("-".join(protocols), protocols, count=50)
            return
        with pytest.raises(AerospikeConnectionError, match=PROTOCOL_ERROR):
            await _connect_and_load("-".join(protocols), protocols, count=1)


class TestRejectedCertificate:
    async def test_a_rejected_certificate_leaves_no_write_in_doubt_that_the_server_never_read(
        self,
    ):
        """A client whose certificate is put on the server's blacklist goes on
        over the connections it has, and every connection it opens from then
        on is refused. Over TLS 1.3 the refusal arrives only on the first read
        of a connection. No write may be reported in doubt unless the server
        has it.
        """
        client = await new_client(_policy("client"), _seed())
        # The connection failure counters belong to the operational tier.
        metrics_policy = MetricsPolicy()
        metrics_policy.operational = True
        client.enable_metrics(metrics_policy)
        # Reads what the server has, with a certificate that is not refused.
        checker = await new_client(_policy("checker"), _seed())

        # A light load, so the client holds a few connections.
        stop = asyncio.Event()

        async def light():
            i = 0
            while not stop.is_set():
                try:
                    await client.put(_key("light"), {"v": i})
                except AerospikeError:
                    pass
                i += 1
                await asyncio.sleep(0.02)

        light_task = asyncio.create_task(light())
        await asyncio.sleep(1)

        # The server reads the blacklist again every second.
        with open(f"{_env('TLS13_DIR')}/blacklist.txt", "a") as blacklist:
            blacklist.write(f"{_env('TLS13_CLIENT_SERIAL')}\n")
        await asyncio.sleep(3)

        policy = WritePolicy()
        policy.total_timeout = BURST_WRITE_TIMEOUT_MS
        policy.socket_timeout = BURST_WRITE_TIMEOUT_MS
        refused_before = client.metrics().cluster_aggregated.connections_tls_errors
        ends = time.monotonic() + BURST_SECONDS
        ok = 0
        failed = 0
        in_doubt = []
        kinds = {}

        async def worker(number):
            nonlocal ok, failed
            i = 0
            while time.monotonic() < ends:
                started = time.monotonic()
                name = f"burst-{number}-{i}"
                i += 1
                try:
                    await client.put(_key(name), {"v": 1}, policy=policy)
                    ok += 1
                except AerospikeError as e:
                    failed += 1
                    if e.in_doubt:
                        in_doubt.append(name)
                    kind = (type(e).__name__, e.result_code, e.in_doubt)
                    kinds[kind] = kinds.get(kind, 0) + 1
                # One write every BURST_PACE_SECONDS at most, so that a run in
                # which writes fail fast does not make more of them.
                await asyncio.sleep(max(0.0, BURST_PACE_SECONDS - (time.monotonic() - started)))

        await asyncio.gather(*(worker(n) for n in range(BURST_WORKERS)))
        stop.set()
        await light_task

        # A write in doubt that the server does not have was never read by it.
        never_read = [name for name in in_doubt if not await checker.exists(_key(name))]
        refused = client.metrics().cluster_aggregated.connections_tls_errors - refused_before
        print(
            f"TLS13-RESULT check=R17 server={SERVER} ok={ok} failed={failed} "
            f"in_doubt={len(in_doubt)} in_doubt_never_read={len(never_read)} "
            f"opens_refused={refused}"
        )
        for kind, count in sorted(kinds.items(), key=str):
            print(f"TLS13-SAMPLE {kind} count={count}")
        await checker.close()
        await client.close()

        # The server does refuse the certificate by now.
        with pytest.raises(AerospikeConnectionError):
            refused = await new_client(_policy("client"), _seed())
            await refused.close()
        # Without a refused open, the burst met no refusal and proved nothing.
        assert refused > 0, "the burst opened no connection that the server refused"
        assert never_read == [], "writes were reported in doubt that the server never read"
