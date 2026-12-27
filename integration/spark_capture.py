"""Capture only the synthetic Spark job's local stages page on CI."""
import contextlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
from urllib.request import urlopen


def capture(spark, frame):
    if os.environ.get("CAPTURE_SPARK") != "1":
        return
    root = Path("spark-evidence")
    root.mkdir(exist_ok=True)
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        frame.explain("formatted")
    (root / "physical-plan.txt").write_text(out.getvalue())
    context = spark.sparkContext
    if not context.uiWebUrl:
        raise RuntimeError("Enable Spark UI for evidence capture")
    from urllib.parse import urlsplit
    url = "http://127.0.0.1:" + str(urlsplit(context.uiWebUrl).port)
    with urlopen(f"{url}/api/v1/applications/{context.applicationId}/stages", timeout=20) as response:
        stages = json.load(response)
    fields = ("stageId", "attemptId", "status", "numTasks", "numFailedTasks",
              "executorRunTime", "inputRecords", "shuffleReadBytes", "shuffleWriteBytes")
    stats = [{k: stage.get(k) for k in fields} for stage in stages]
    if not stats:
        raise RuntimeError("No stages recorded")
    (root / "stages.json").write_text(json.dumps(stats, indent=2))
    with open(os.environ.get("GITHUB_STEP_SUMMARY", root / "summary.md"), "a") as summary:
        print("## Spark stages on the CI runner\n", file=summary)
        print("| Stage | State | Tasks | Failed tasks | Shuffle read (bytes) |", file=summary)
        print("|---|---|---:|---:|---:|", file=summary)
        for s in stats[:20]:
            print("| {stageId} | {status} | {numTasks} | {numFailedTasks} | {shuffleReadBytes} |".format(**s), file=summary)
    chrome = shutil.which("google-chrome") or shutil.which("chromium")
    if chrome:
        with tempfile.TemporaryDirectory() as profile:
            try:
                subprocess.run([chrome, "--headless", "--disable-gpu", "--no-first-run",
                                "--user-data-dir=" + profile, "--window-size=1440,1050",
                                "--screenshot=" + str((root / "stages.png").resolve()),
                                url + "/stages/"], timeout=45, check=True)
                return
            except (subprocess.SubprocessError, OSError):
                pass
    print("::warning::Stage metrics and plan saved. Browser capture unavailable.")
