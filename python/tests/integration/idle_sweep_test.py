# Copyright 2025-2026 Aerospike, Inc.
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

"""The idle sweep: runtime workers return free memory once a client goes idle.

The idle time is read once per process from ``AEROSPIKE_PNC_IDLE_SWEEP_MS``,
so each case runs in a fresh interpreter with a short setting. The cases
count sweeps; how much memory a sweep returns depends on the allocator and
the host, and is not asserted.
"""

import json
import os
import subprocess
import sys
import textwrap

import pytest


# Long enough that setup (connecting, the first operation) on a slow host
# does not read as idle before the operations under test begin.
_IDLE_MS = "1000"
# Longer than ``_IDLE_MS`` plus two of the sweep task's 500 ms ticks.
_IDLE_WAIT = 2.5

_PRELUDE = textwrap.dedent("""\
    import asyncio, json, sys, time
    from aerospike_native import (
        ClientPolicy, Key, PartitionFilter, QueryPolicy, Statement,
        new_client, new_client_blocking,
    )
    from aerospike_native._native import _idle_sweep_counts

    HOST, ALTERNATE, IDLE_WAIT = sys.argv[1], sys.argv[2] == "1", float(sys.argv[3])
    NS, SET = "test", "_idle_sweep"

    def policy(per_client_workers=None):
        cp = ClientPolicy()
        cp.use_services_alternate = ALTERNATE
        if per_client_workers:
            cp.per_client_runtime_workers = per_client_workers
        return cp
""")

_BLOCKING_IDLE = _PRELUDE + textwrap.dedent("""\
    client = new_client_blocking(policy(), HOST)
    client.put_blocking(Key(NS, SET, 0), {"n": 0})
    before = _idle_sweep_counts()
    for i in range(200):
        client.put_blocking(Key(NS, SET, i), {"n": i})
    busy = _idle_sweep_counts()
    time.sleep(IDLE_WAIT)
    idle = _idle_sweep_counts()
    client.close_blocking()
    print(json.dumps({"before": before, "busy": busy, "idle": idle}))
""")

_BLOCKING_QUERY = _PRELUDE + textwrap.dedent("""\
    client = new_client_blocking(policy(), HOST)
    for i in range(300):
        client.put_blocking(Key(NS, SET, i), {"n": i})
    before = _idle_sweep_counts()
    started = time.monotonic()
    rows = 0
    records = client.query_blocking(
        Statement(NS, SET, ["n"]), PartitionFilter.all(), policy=QueryPolicy(),
    )
    for _record in records:
        rows += 1
        time.sleep(0.01)
    elapsed = time.monotonic() - started
    during = _idle_sweep_counts()
    time.sleep(IDLE_WAIT)
    after = _idle_sweep_counts()
    client.close_blocking()
    print(json.dumps({
        "rows": rows, "elapsed": elapsed,
        "before": before, "during": during, "after": after,
    }))
""")

_TWO_RUNTIMES = _PRELUDE + textwrap.dedent("""\
    async def main():
        shared = await new_client(policy(), HOST)
        own = await new_client(policy(per_client_workers=2), HOST)
        for client in (shared, own):
            await client.put(Key(NS, SET, 0), {"n": 0})
        before = _idle_sweep_counts()
        for client in (shared, own):
            await asyncio.gather(*[
                client.put(Key(NS, SET, i), {"n": i}) for i in range(100)
            ])
        busy = _idle_sweep_counts()
        await asyncio.sleep(IDLE_WAIT)
        idle = _idle_sweep_counts()
        await shared.close()
        await own.close()
        print(json.dumps({"before": before, "busy": busy, "idle": idle}))

    asyncio.run(main())
""")


def _run(script, host, use_services_alternate, tmp_path, idle_sweep_ms):
    path = tmp_path / "idle_sweep_case.py"
    path.write_text(script)
    result = subprocess.run(
        [sys.executable, str(path), host, "1" if use_services_alternate else "0",
         str(_IDLE_WAIT)],
        capture_output=True,
        text=True,
        timeout=120,
        env={**os.environ, "AEROSPIKE_PNC_IDLE_SWEEP_MS": idle_sweep_ms},
    )
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout.strip().splitlines()[-1])


def _assert_no_early_sweep(counts):
    # A sweep during setup starts the 30 s spacing, which would hold back
    # the sweep the test waits for.
    assert counts["before"][0] == 0, (
        "a sweep ran during setup: connecting or the first operation took "
        f"longer than {_IDLE_MS} ms"
    )


@pytest.fixture
def host(aerospike_host):
    if not aerospike_host:
        pytest.skip("AEROSPIKE_HOST not set")
    return aerospike_host


def test_workers_are_swept_once_the_client_goes_idle(
    host, use_services_alternate, tmp_path
):
    counts = _run(_BLOCKING_IDLE, host, use_services_alternate, tmp_path, _IDLE_MS)
    _assert_no_early_sweep(counts)
    assert counts["busy"][0] == counts["before"][0]
    assert counts["idle"][0] > counts["busy"][0]
    # The only runtime in this process is the shared one.
    assert counts["idle"][1] == 0


def test_zero_turns_the_sweep_off(host, use_services_alternate, tmp_path):
    counts = _run(_BLOCKING_IDLE, host, use_services_alternate, tmp_path, "0")
    assert counts["idle"][0] == 0


def test_iterating_a_blocking_query_is_not_idle(
    host, use_services_alternate, tmp_path
):
    """Each row pulled from a blocking query counts as activity.

    The query runs for longer than the idle time plus two ticks while the
    caller consumes it slowly; a sweep during that time would mean iteration
    was read as idle.
    """
    counts = _run(_BLOCKING_QUERY, host, use_services_alternate, tmp_path, _IDLE_MS)
    _assert_no_early_sweep(counts)
    assert counts["rows"] >= 300
    # Long enough that a sweep would have fired had iteration not counted.
    assert counts["elapsed"] > _IDLE_WAIT
    assert counts["during"][0] == counts["before"][0]
    assert counts["after"][0] > counts["during"][0]


def test_shared_and_per_client_runtimes_are_each_swept(
    host, use_services_alternate, tmp_path
):
    counts = _run(_TWO_RUNTIMES, host, use_services_alternate, tmp_path, _IDLE_MS)
    _assert_no_early_sweep(counts)
    assert counts["busy"][0] == counts["before"][0]
    busy_sweeps, busy_per_client, _short = counts["busy"]
    sweeps, per_client, _short = counts["idle"]
    assert per_client - busy_per_client >= 1
    assert (sweeps - per_client) - (busy_sweeps - busy_per_client) >= 1
