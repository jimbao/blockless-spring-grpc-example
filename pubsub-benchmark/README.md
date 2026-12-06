# Pub/Sub helping-executor benchmark

This standalone Maven module extends the PostgreSQL benchmark idea from the Spring/gRPC example:
each received message performs the same seeded count query with a configurable PostgreSQL
`pg_sleep` delay. It uses Google's real Java `Subscriber` and StreamingPull transport against
the official local Pub/Sub emulator. No production project or cloud credentials are used.

[Measured results](RESULTS.md): about 3.8x versus four fixed callback workers when the database has headroom.

## Run

Requires Java 21+, Maven, Python 3 and Docker (or a compatible CLI).

```sh
python3 pubsub-benchmark/scripts/run.py
# Fast functional smoke check; not enough repetitions for a performance conclusion:
python3 pubsub-benchmark/scripts/run.py --quick --output pubsub-benchmark/results-smoke
```

The runner fetches Blockless PR #41 at the exact commit
`5c6b5013d143f512a64d39bd6f523e4ca55f346a`, builds/tests its core and this module,
starts disposable PostgreSQL 18 and the official Pub/Sub emulator, then runs two fresh
JVMs. Each JVM warms every scenario once and measures three rounds, rotating scenario
order. Downloads and Maven artifacts stay under this module's ignored `.work/` directory.
Only containers created by that invocation are removed. Services bind to loopback
using dynamically allocated ports. Image IDs/digests and JVM settings are saved.

Defaults: 200 messages/trial; four callback platform workers; 60 additional helped
tasks; 64 outstanding messages; one StreamingPull stream; database pools 4 and 16;
query delays 10, 50 and 100 ms. The JVM sees four processors via
`-XX:ActiveProcessorCount=4`; this controls JVM sizing, not an OS CPU quota.

## Scenarios

| Scenario | Callback executor | Query execution |
|---|---|---|
| PT_DIRECT | fixed platform pool of 4 | direct JDBC |
| PT_BLOCKLESS | fixed platform pool of 4 | `Blockless.get(callable)` |
| HELPING_DIRECT | helping executor, 4 workers + max 60 helped | direct JDBC (negative control) |
| HELPING_BLOCKLESS | helping executor, 4 workers + max 60 helped | `Blockless.get(callable)` |
| PT_DB_SIZED_DIRECT | fixed platform pool matching at least the DB pool | direct JDBC |
| VT_DIRECT | one virtual thread per callback | direct JDBC |
| VT_BLOCKLESS | one virtual thread per callback | `Blockless.get(callable)` |

Every executor uses the same `ScheduledWorkerExecutor` adapter. Immediate tasks
(including inherited `submit`) go to workers; scheduled task bodies go to an independent
JDK scheduler. The adapter owns and awaits both delegates. It implements Google's
`ScheduledExecutorService` requirement without moving business processing out of
the subscriber callback. Pub/Sub's separate system executor retains its default
handling of acknowledgments, lease extension and connection management.

Helping only activates at supported Blockless waits. The original platform callback
keeps its stack while dispatching queued callbacks onto virtual threads. The test
records actual platform/virtual callback counts and rejects a supposed helping trial
that did no helping. The direct-JDBC negative control should remain platform-bound.

## What is measured

Each trial creates a fresh topic/subscription and publishes the entire numbered
backlog before starting the subscriber. Publishing, connection-pool warmup, topic
creation and subscriber shutdown are outside the throughput interval. Throughput is:

`unique successful messages / (last ack() call - first callback entry)`

Subscriber startup and total time from startup request are also recorded. This is
a finite-backlog consumption benchmark; it is not an open-loop arrival-rate/SLO test.
`ack()` enqueues the acknowledgment: the endpoint is not a server-confirmed ack.
Every query must return 20, and all 200 unique messages must complete. Errors fail
the run; the analyzer also rejects redeliveries rather than reporting inflated
throughput. No performance threshold is asserted.

Raw JSON and CSV include median/min/max throughput, callback p50/p95,
connection-acquisition p50/p95, query p50/p95, peak active callbacks, thread types,
duplicates and process CPU time (the latter includes subscriber startup/shutdown).
The query delay is a configured minimum, not a guarantee of exact wall-clock latency.
Database connection-pool warmup is performed outside timing.

A pool of 4 is a bottleneck control: with four callback workers already keeping
four connections busy, helping should not create more database capacity. A pool
of 16 leaves headroom above the four-worker baseline. Compare helping with
`VT_DIRECT` and `PT_DB_SIZED_DIRECT` to identify whether any gain comes from higher
concurrency rather than a unique improvement in I/O itself.

The emulator can differ from production Pub/Sub. Results support conclusions
about this client/query/executor setup, not GCP service capacity. Message ordering
is disabled: within one ordering key, concurrency is intentionally constrained
and the same speedup should not be assumed.

## Parameters and reports

```sh
python3 pubsub-benchmark/scripts/run.py \
  --messages 400 --rounds 5 --warmups 2 --forks 3 \
  --workers 4 --max-helped 60 --outstanding 64 \
  --db-pools 4,16 --delays-ms 10,50,100 \
  --output pubsub-benchmark/results-long
python3 pubsub-benchmark/scripts/analyze.py pubsub-benchmark/results-long
```

Use a fresh output directory for each experiment. Existing fork files are rejected.
Do not merge reports from different environments or configurations. `run.json`
contains image digests and revision; `fork-*.json` retain every measured sample.
`summary.csv` and `summary.md` contain medians/ranges across the independent forks.
Use an image reference with `@sha256:...` via `--emulator-image`/`--postgres-image`
to repeat with identical image content.

The opt-in GitHub Actions workflow runs the same script and uploads raw reports.
It installs no benchmarks into the Spring application's normal test lifecycle.
