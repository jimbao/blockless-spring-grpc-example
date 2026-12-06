# Measured Pub/Sub results

The helping executor increased consumption throughput by about **3.8x** versus four
fixed platform callback workers when 16 database connections were available.
It matched virtual-thread callbacks and a platform pool sized to the database.
With four database connections, there was no throughput improvement.

[Successful GitHub Actions run](https://github.com/jimbao/blockless-spring-grpc-example/actions/runs/47656202171)
on 2026-12-06. Measured harness commit: `c1e117b64ab48fd1164294c004e77b5324c58b1d`.
Blockless PR #41 commit: `5c6b5013d143f512a64d39bd6f523e4ca55f346a`.

## Median messages per second

| DB connections | Query delay ms | Fixed PT, 4 workers | Helping + Blockless | VT direct | DB-sized PT direct | Helping / fixed PT |
|---:|---:|---:|---:|---:|---:|---:|
| 4 | 10 | 385.11 | 382.87 | 382.47 | 385 | 0.994x |
| 4 | 50 | 79.44 | 79.34 | 79.36 | 79.45 | 0.999x |
| 4 | 100 | 39.45 | 39.43 | 39.44 | 39.45 | 0.999x |
| 16 | 10 | 386.6 | 1475.07 | 1469.99 | 1480.67 | 3.815x |
| 16 | 50 | 79.44 | 305.24 | 305.32 | 305.69 | 3.842x |
| 16 | 100 | 39.44 | 151.64 | 151.65 | 151.78 | 3.845x |

At 50 ms and 16 connections, the six helping samples ranged from **305.14 to
305.45 msg/s**. Fixed PT + Blockless alone reached 79.32 msg/s, and helping +
direct JDBC without a supported Blockless wait reached 79.42 msg/s. These negative
controls show why both the executor and the supported wait are needed.

## Conditions and limits

Google Pub/Sub Java client 1.161.0, official Pub/Sub emulator, PostgreSQL 18,
Temurin Java 21.0.13, JVM ActiveProcessorCount=4. Four ordinary callback workers,
maxHelped=60, maxOutstandingMessages=64, one StreamingPull stream, no ordering keys.

Two separate JVMs, one warmup and three measured rounds in each, 200 messages per
trial: six samples per cell, 252 measured trials and 50,400 unique measured
messages. All returned the expected query count, with zero errors/redeliveries.
The 41 core tests and six adapter contract tests passed in CI.

Throughput measures a prepublished finite backlog, from first callback entry to
last successful ack() call. Startup is recorded separately. It does not include
server confirmation of acknowledgments. The query delay is a configured minimum;
actual query/connection-wait latencies are retained in the raw reports.

For context, 200 messages take at least 50 waves with four connections and 13
waves with sixteen. The ideal finite-batch speedup is therefore about 50/13 =
3.85x, before overhead. The measured result is close to that simple model.

The gain is increased concurrency while keeping a fixed base of platform
callback workers. JVM carrier threads also exist; four workers is not a cap on
all native threads. These results do not establish production GCP service capacity
or a benefit for serialized work on one ordering key.

[Raw JSON, CSV, image digests, callback thread counts and test reports](https://github.com/jimbao/blockless-spring-grpc-example/actions/runs/47656202171/artifacts/15990424343)
are retained as a workflow artifact (expires 2027-03-06).
