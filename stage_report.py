"""Render the stage metrics from the synthetic CI run without external scripts."""
from pathlib import Path
import json
import os
from html import escape


def render(root):
    records = json.loads((root / "stages.json").read_text())
    trial = json.loads((root / "benchmark.json").read_text())
    if not records:
        raise ValueError("No stages")
    total = sum(r["numTasks"] for r in records)
    failed = sum(r["numFailedTasks"] for r in records)
    peak = max(1, max(r["executorRunTime"] for r in records))
    repo = escape(os.environ.get("GITHUB_REPOSITORY", "Local test"))
    sha = escape(os.environ.get("GITHUB_SHA", "local")[:12])
    html = ["""<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Spark pipeline report</title>
<style>
body{font:16px system-ui;background:#f4f7fa;color:#173348;max-width:980px;margin:4% auto;padding:1rem}
small{color:#32637b}section{display:flex;flex-wrap:wrap;gap:12px}
article,table{background:white;border:1px solid #d9e3e8;border-radius:10px}
article{flex:1;padding:20px;min-width:130px}b{font-size:28px;display:block}
table{width:100%;border-spacing:0}td,th{text-align:left;border-bottom:1px solid #e3ecf0;padding:10px}
progress{accent-color:#00796b;width:80px}.warn{color:#9b3017}div{overflow:auto}
</style><body>""", f"<small>{repo} / {sha}</small><h1>Spark execution report</h1>",
            "<p>GitHub Actions · synthetic workload · local Spark</p><section>"]
    for label, value in (("Stage attempts", len(records)), ("Tasks", total), ("Failed tasks", failed)):
        html.append(f"<article>{label}<b>{value}</b></article>")
    html.append("</section><h2>Stage activity</h2><div><table><tr><th>Stage</th><th>State</th>"
                "<th>Tasks</th><th>Failed</th><th>Shuffle read (B)</th><th>Executor time (ms)</th></tr>")
    for r in sorted(records, key=lambda x: x["stageId"]):
        status = escape(r["status"])
        elapsed = int(r["executorRunTime"])
        html.append(f'<tr><td>{r["stageId"]}.{r["attemptId"]}</td><td>{status}</td>'
                    f'<td>{r["numTasks"]}</td><td>{r["numFailedTasks"]}</td><td>{r["shuffleReadBytes"]}</td>'
                    f'<td><progress max="{peak}" value="{elapsed}"></progress> {elapsed}</td></tr>')
    html.append("</table></div><p>Executor times sum task work and can exceed elapsed wall time.</p>"
                f'<h2>Separate SQLite lookup benchmark</h2><p>{trial["rows"]:,} rows · '
                f'{trial["pairs"]} timed pairs · scan {trial["scan_ms"]} ms · '
                f'indexed {trial["indexed_ms"]} ms · build {trial["build_ms"]} ms</p></body></html>')
    (root / "report.html").write_text("".join(html), encoding="utf-8")


if __name__ == "__main__":
    render(Path("spark-evidence"))
