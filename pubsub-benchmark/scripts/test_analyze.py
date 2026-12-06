import copy
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

SPEC = importlib.util.spec_from_file_location("analyze", Path(__file__).with_name("analyze.py"))
analyze = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(analyze)


class AnalyzeTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        (self.directory / "run.json").write_text(json.dumps({
            "settings": {"forks": 2}, "quickSmokeOnly": False}))
        self.report = {
            "blocklessSha": "pinned", "harnessRevision": "harness", "pubsubVersion": "pinned",
            "config": {"seed": 1, "dbPools": [16], "delaysMs": [50], "rounds": 1, "messages": 200},
            "environment": {"javaVersion": "21", "jvmArguments": [
                "-XX:ActiveProcessorCount=4", "-Dbenchmark.seed=1", "-Dbenchmark.output=fork-1.json"]},
            "samples": [{"dbPool": 16, "delayMs": 50, "mode": mode, "round": 0,
                         "messages": 200, "errors": 0, "duplicates": 0, "durationMs": 1000,
                         "messagesPerSecond": 200, "queryP50Ms": 50,
                         "connectionWaitP95Ms": 0, "callbackP95Ms": 50,
                         "virtualCallbacks": 0, "platformCallbacks": 200}
                        for mode in analyze.MODES]}
        self.write(1, self.report)
        other = copy.deepcopy(self.report)
        other["config"]["seed"] = 2
        other["environment"]["jvmArguments"][-2:] = [
            "-Dbenchmark.seed=2", "-Dbenchmark.output=fork-2.json"]
        self.write(2, other)

    def write(self, fork, report):
        (self.directory / f"fork-{fork}.json").write_text(json.dumps(report))

    def test_accepts_independent_forks_and_combines_repetitions(self):
        rows, _ = analyze.summarize(self.directory)
        self.assertEqual(len(analyze.MODES), len(rows))
        self.assertTrue(all(row["samples"] == 2 for row in rows))
        self.assertTrue(all(row["median_messages_per_second"] == 200 for row in rows))

    def test_rejects_missing_trial(self):
        self.report["samples"].pop()
        self.write(1, self.report)
        with self.assertRaisesRegex(ValueError, "Missing/unexpected"):
            analyze.summarize(self.directory)

    def test_rejects_redelivery_and_error_samples(self):
        for field in ("duplicates", "errors"):
            with self.subTest(field=field):
                report = copy.deepcopy(self.report)
                report["samples"][0][field] = 1
                self.write(1, report)
                with self.assertRaises(ValueError):
                    analyze.summarize(self.directory)

    def test_rejects_different_jvm_configuration(self):
        self.report["environment"]["jvmArguments"][0] = "-XX:ActiveProcessorCount=2"
        self.write(1, self.report)
        with self.assertRaisesRegex(ValueError, "Incompatible"):
            analyze.summarize(self.directory)

    def test_rejects_missing_fork(self):
        (self.directory / "fork-2.json").unlink()
        with self.assertRaisesRegex(ValueError, "Missing JVM fork"):
            analyze.summarize(self.directory)


if __name__ == "__main__":
    unittest.main()
