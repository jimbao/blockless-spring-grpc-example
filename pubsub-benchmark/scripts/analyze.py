#!/usr/bin/env python3
"""Validate complete runs and summarize batch-consumption throughput without speed assertions."""
import csv
import json
from pathlib import Path
import statistics
import sys

MODES = ("PT_DIRECT", "PT_BLOCKLESS", "HELPING_DIRECT", "HELPING_BLOCKLESS",
         "PT_DB_SIZED_DIRECT", "VT_DIRECT", "VT_BLOCKLESS")


def summarize(directory):
    groups = {}
    paths = sorted(directory.glob("fork-*.json"))
    if not paths:
        raise ValueError("No fork reports")
    metadata = json.loads((directory / "run.json").read_text())
    if len(paths) != metadata["settings"]["forks"]:
        raise ValueError("Missing JVM fork reports")
    reference = None
    for path in paths:
        report = json.loads(path.read_text())
        config = dict(report["config"])
        config.pop("seed")
        environment = dict(report["environment"])
        environment["jvmArguments"] = [arg for arg in environment["jvmArguments"]
                                       if not arg.startswith(("-Dbenchmark.output=", "-Dbenchmark.seed="))]
        fingerprint = (report["blocklessSha"], report["harnessRevision"],
                       report["pubsubVersion"], config, environment)
        if reference is None:
            reference = fingerprint
        elif fingerprint != reference:
            raise ValueError("Incompatible environment/configuration across forks")
        expected = {(pool, delay, mode, round_no)
                    for pool in config["dbPools"] for delay in config["delaysMs"]
                    for mode in MODES for round_no in range(config["rounds"])}
        actual = set()
        for sample in report["samples"]:
            key = (sample["dbPool"], sample["delayMs"], sample["mode"], sample["round"])
            if key in actual:
                raise ValueError(f"Repeated trial in {path}: {key}")
            actual.add(key)
            if sample["messages"] != config["messages"] or sample["errors"]:
                raise ValueError(f"Failed/incomplete trial in {path}")
            if sample["duplicates"]:
                raise ValueError(f"Redeliveries in {path}: inspect before comparing performance")
            if sample["durationMs"] <= 0 or sample["messagesPerSecond"] <= 0:
                raise ValueError(f"Invalid duration in {path}")
            groups.setdefault(key[:3], []).append(sample)
        if expected != actual:
            raise ValueError(f"Missing/unexpected trials in {path}: {expected ^ actual}")

    rows = []
    for (pool, delay, mode), samples in sorted(groups.items()):
        rate = statistics.median(s["messagesPerSecond"] for s in samples)
        baseline = statistics.median(s["messagesPerSecond"] for s in groups[(pool, delay, "PT_DIRECT")])
        rows.append({
            "db_pool": pool, "delay_ms": delay, "mode": mode, "samples": len(samples),
            "median_messages_per_second": round(rate, 2),
            "min_messages_per_second": round(min(s["messagesPerSecond"] for s in samples), 2),
            "max_messages_per_second": round(max(s["messagesPerSecond"] for s in samples), 2),
            "speedup_vs_pt_direct": round(rate / baseline, 3),
            "median_query_p50_ms": round(statistics.median(s["queryP50Ms"] for s in samples), 2),
            "median_connection_wait_p95_ms": round(statistics.median(
                s["connectionWaitP95Ms"] for s in samples), 2),
            "median_callback_p95_ms": round(statistics.median(s["callbackP95Ms"] for s in samples), 2),
            "virtual_callbacks": sum(s["virtualCallbacks"] for s in samples),
            "platform_callbacks": sum(s["platformCallbacks"] for s in samples),
        })
    return rows, metadata


def main():
    directory = Path(sys.argv[1])
    rows, metadata = summarize(directory)
    with (directory / "summary.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    lines = ["# Pub/Sub subscriber benchmark", "",
             "Actual Google Java client, local Pub/Sub emulator, PostgreSQL pg_sleep.",
             "Throughput: unique successfully processed messages / time from first callback to last ack() call.",
             "This measures batch consumption; startup is recorded separately. It does not measure confirmed broker acknowledgments or production GCP throughput.",
             "The response delay is a configured minimum; actual query and connection-wait times are recorded.",
             ""]
    if metadata["quickSmokeOnly"]:
        lines += ["**Smoke run only: too few repetitions for a performance conclusion.**", ""]
    lines += ["| DB pool | Delay ms | Mode | Median msg/s | Min–max msg/s | Speedup vs PT |",
              "|---:|---:|---|---:|---:|---:|"]
    for row in rows:
        lines.append(f"| {row['db_pool']} | {row['delay_ms']} | {row['mode']} | "
                     f"{row['median_messages_per_second']} | "
                     f"{row['min_messages_per_second']}–{row['max_messages_per_second']} | "
                     f"{row['speedup_vs_pt_direct']}× |")
    lines += ["", "All trials passed result checks, completed every unique message and had zero errors/redeliveries.",
              "Raw JSON retains JVM/environment settings, startup, callback/query latency, connection waits, and actual callback thread types.",
              "Higher throughput relative to a small platform pool demonstrates increased concurrency, not faster database queries.",
              "Compare HELPING_BLOCKLESS with VT_DIRECT and PT_DB_SIZED_DIRECT as well as PT_DIRECT.",
              ""]
    (directory / "summary.md").write_text("\n".join(lines))
    print("\n".join(lines))


if __name__ == "__main__":
    main()
