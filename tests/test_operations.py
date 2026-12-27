import json
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parent
if ROOT.name == "tests":
    ROOT = ROOT.parent
sys.path.insert(0, str(ROOT))
from benchmark_report import measure


class OperationalChecks(unittest.TestCase):
    def test_covering_index(self):
        result = measure(5000, 2)
        self.assertEqual(result["matched"], 5)
        self.assertIn("COVERING INDEX", str(result["plans"][1]))

    def test_recorded_experiment(self):
        record = json.loads((ROOT / "evidence/benchmark.json").read_text())
        self.assertEqual(record["rows"], 100000)
        self.assertEqual(record["groups"], 12)
        self.assertEqual([len(t) for t in record["timings_ms"]], [9, 9])

    def test_alarm(self):
        resources = json.loads((ROOT / "infra/main.tf.json").read_text())["resource"]
        if "azurerm_monitor_metric_alert" in resources:
            alarm = resources["azurerm_monitor_metric_alert"]["failure"]
            self.assertEqual(alarm["criteria"][0]["metric_name"], "PipelineFailedRuns")
            self.assertEqual(alarm["criteria"][0]["threshold"], 0)
            self.assertTrue(alarm["action"][0]["action_group_id"])
        else:
            from infra.outcome import send
            alarm = resources["aws_cloudwatch_metric_alarm"]["failure"]
            client = Mock()
            for state, expected in (("failure", 1), ("success", 0)):
                send(client, state)
                payload = client.put_metric_data.call_args.kwargs
                self.assertEqual(payload["Namespace"], alarm["namespace"])
                metric = payload["MetricData"][0]
                self.assertEqual(metric["Value"], expected)
                self.assertEqual(metric["MetricName"], alarm["metric_name"])
                self.assertEqual(metric["Dimensions"][0]["Value"], alarm["dimensions"]["Project"])
            with self.assertRaises(ValueError):
                send(client, "unknown")

    def test_dashboard(self):
        import tempfile
        from stage_report import render
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            (folder / "benchmark.json").write_bytes((ROOT / "evidence/benchmark.json").read_bytes())
            stage = dict(stageId=1, attemptId=0, status="FAILED", numTasks=2,
                         numFailedTasks=1, executorRunTime=0, shuffleReadBytes=1024)
            (folder / "stages.json").write_text(json.dumps([stage]))
            render(folder)
            output = (folder / "report.html").read_text(encoding="utf-8")
            self.assertIn("FAILED", output)
            self.assertIn("1024", output)
