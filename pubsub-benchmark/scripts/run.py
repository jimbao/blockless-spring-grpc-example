#!/usr/bin/env python3
"""Build a pinned Blockless PR, run real local services, and measure independent JVM forks."""
import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
SHA = "5c6b5013d143f512a64d39bd6f523e4ca55f346a"


def run(command, **kwargs):
    print("+", " ".join(map(str, command)), flush=True)
    return subprocess.run(list(map(str, command)), check=True, **kwargs)


def output(command):
    return subprocess.check_output(list(map(str, command)), text=True).strip()


def wait_port(port, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(0.25)
    raise TimeoutError(f"Port {port} did not become ready")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--messages", type=int, default=200)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--forks", type=int, default=2)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--max-helped", type=int, default=60)
    parser.add_argument("--outstanding", type=int, default=64)
    parser.add_argument("--db-pools", default="4,16")
    parser.add_argument("--delays-ms", default="10,50,100")
    parser.add_argument("--active-processors", type=int, default=4)
    parser.add_argument("--quick", action="store_true", help="one short smoke run, not a performance result")
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--docker", default="docker", help="Docker-compatible CLI; honors DOCKER_HOST")
    parser.add_argument("--emulator-image", default="gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators")
    parser.add_argument("--postgres-image", default="postgres:18")
    parser.add_argument("--output", type=Path, default=ROOT / "results")
    args = parser.parse_args()
    if args.quick:
        args.messages, args.rounds, args.warmups, args.forks = 40, 1, 1, 1
        args.db_pools, args.delays_ms = "16", "50"
    if args.forks < 1:
        parser.error("--forks must be positive")
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=True)
    if list(args.output.glob("fork-*.json")):
        parser.error("output already contains fork reports; choose a fresh --output directory")

    work = ROOT / ".work"
    work.mkdir(exist_ok=True)
    m2 = work / "m2"
    source = work / "blockless"
    maven = ["mvn", "-B", "-ntp", f"-Dmaven.repo.local={m2}"]
    if not args.skip_build:
        run([sys.executable, "-m", "unittest", "discover", "-s", ROOT / "scripts"])
        if not (source / ".git").exists():
            run(["git", "init", source])
        run(["git", "-C", source, "fetch", "--depth=1", "https://github.com/jimbao/blockless.git", SHA])
        run(["git", "-C", source, "checkout", "--detach", SHA])
        if output(["git", "-C", source, "rev-parse", "HEAD"]) != SHA:
            raise RuntimeError("Unexpected Blockless revision")
        run(maven + ["-f", source / "pom.xml", "-pl", "blockless", "-am", "install"])
        run(maven + ["-f", ROOT / "pom.xml", "verify", "dependency:build-classpath",
                     "-Dmdep.outputFile=target/classpath.txt"])

    classpath = str(ROOT / "target/classes") + os.pathsep + (
        ROOT / "target/classpath.txt").read_text().strip()
    docker = [args.docker]
    run(docker + ["pull", args.postgres_image])
    run(docker + ["pull", args.emulator_image])
    token = uuid.uuid4().hex[:12]
    db, emulator = f"blockless-db-{token}", f"blockless-pubsub-{token}"
    started = []
    try:
        run(docker + ["run", "--rm", "-d", "--name", db,
                      "-e", "POSTGRES_DB=benchmark", "-e", "POSTGRES_USER=benchmark",
                      "-e", "POSTGRES_PASSWORD=benchmark", "-p", "127.0.0.1::5432",
                      args.postgres_image])
        started.append(db)
        run(docker + ["run", "--rm", "-d", "--name", emulator,
                      "-p", "127.0.0.1::8085", args.emulator_image,
                      "gcloud", "beta", "emulators", "pubsub", "start",
                      "--project=blockless-benchmark", "--host-port=0.0.0.0:8085"])
        started.append(emulator)
        db_port = int(output(docker + ["port", db, "5432/tcp"]).splitlines()[0].rsplit(":", 1)[1])
        emulator_port = int(output(docker + ["port", emulator, "8085/tcp"]).splitlines()[0].rsplit(":", 1)[1])
        wait_port(db_port)
        wait_port(emulator_port)
        deadline = time.monotonic() + 60
        while subprocess.run(docker + ["exec", db, "pg_isready", "-U", "benchmark"],
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode:
            if time.monotonic() >= deadline:
                raise TimeoutError("PostgreSQL did not become ready")
            time.sleep(0.25)
        images = {name: json.loads(output(docker + ["image", "inspect", image]))[0]
                  for name, image in [("postgres", args.postgres_image), ("pubsub", args.emulator_image)]}
        digests = {name: {"id": image["Id"], "digests": image.get("RepoDigests", [])}
                   for name, image in images.items()}
        revision = output(["git", "-C", ROOT, "rev-parse", "HEAD"])
        (args.output / "run.json").write_text(json.dumps({
            "blocklessSha": SHA, "harnessRevision": revision,
            "quickSmokeOnly": args.quick, "images": digests,
            "settings": {key: str(value) if isinstance(value, Path) else value
                         for key, value in vars(args).items()}
        }, indent=2) + "\n")
        for fork in range(1, args.forks + 1):
            properties = {
                "benchmark.pubsubHost": f"127.0.0.1:{emulator_port}",
                "benchmark.jdbcUrl": f"jdbc:postgresql://127.0.0.1:{db_port}/benchmark",
                "benchmark.messages": args.messages, "benchmark.rounds": args.rounds,
                "benchmark.warmups": args.warmups, "benchmark.workers": args.workers,
                "benchmark.maxHelped": args.max_helped, "benchmark.outstanding": args.outstanding,
                "benchmark.dbPools": args.db_pools, "benchmark.delaysMs": args.delays_ms,
                "benchmark.seed": 20261206 + fork * 101,
                "benchmark.harnessRevision": revision,
                "benchmark.pubsubImage": json.dumps(digests["pubsub"]),
                "benchmark.postgresImage": json.dumps(digests["postgres"]),
                "benchmark.output": str(args.output / f"fork-{fork}.json"),
            }
            command = ["java", f"-XX:ActiveProcessorCount={args.active_processors}",
                       "-Xms256m", "-Xmx768m", "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn"]
            command += [f"-D{key}={value}" for key, value in properties.items()]
            command += ["-cp", classpath, "org.pjlabs.example.pubsub.PubSubBenchmark"]
            with (args.output / f"fork-{fork}.log").open("w") as log:
                run(command, stdout=log, stderr=subprocess.STDOUT)
        run([sys.executable, ROOT / "scripts/analyze.py", args.output])
    finally:
        for name in reversed(started):
            with (args.output / f"{name}.log").open("w") as log:
                subprocess.run(docker + ["logs", name], stdout=log, stderr=subprocess.STDOUT)
            subprocess.run(docker + ["rm", "-f", name], stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    main()
