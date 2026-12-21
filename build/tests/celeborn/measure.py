# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Run the paired Spark jobs in compare.sh's private test cluster."""
import csv
import json
import os
from pathlib import Path
import re
from statistics import median
import subprocess
import sys
from urllib.request import urlopen

RUNNER = Path(__file__).resolve().with_name("run.sh")
ENDPOINTS = {"remote": "9097", "fuse": "9197"}
WORKERS = {"remote": "9096", "fuse": "9196"}


def counters(label, mode):
    stats = {}
    for service, endpoint in (("worker", WORKERS[mode] + "/metrics/prometheus"),
                              ("fuse", "9003/metrics")):
        with urlopen("http://127.0.0.1:" + endpoint, timeout=10) as response:
            data = response.read().decode()
        Path(f"logs/{label}-{service}.prom").write_text(data)
        for line in data.splitlines():
            match = re.match(r'metrics_(HdfsFlushSize|LocalFlushSize|HdfsFlushCount|LocalFlushCount)'
                             r'_Count\{.*?\} (\d+)', line)
            if match:
                stats[match[1]] = int(match[2])
            match = re.match(r'curvine_fuse_io_bytes_total\{io_type="(read|write)",'
                             r'path_type="curvine",status="success"\} (\d+)', line)
            if match:
                stats["fuse_" + match[1] + "_bytes"] = int(match[2])
    return stats


def check_path(row):
    size = row["shuffle_write_bytes"]
    if row["failed_tasks"] or row["tasks"] != 72 or size != row["shuffle_read_bytes"]:
        raise ValueError("Unexpected task count, failed task or unequal shuffle byte counts")
    if row["mode"] == "remote":
        valid = (row["HdfsFlushSize"] == size and row["client_cv_bytes"] > 0
                 and row["fuse_read_bytes"] == row["fuse_write_bytes"] == 0)
    else:
        valid = (row["LocalFlushSize"] == row["fuse_write_bytes"] == size
                 and row["fuse_read_bytes"] > 0 and row["client_cv_bytes"] == 0)
    if not valid:
        raise ValueError("Storage counters disagree with the selected path. Inspect logs/*.prom")


def run(phase, rows, pair, order, mode):
    label = f"{rows}-{pair:02d}-{order}-{mode}"
    log = Path(f"logs/{label}.log")
    print(f"{phase} {label} -> {log}")
    before = counters(label + "-before", mode)
    env = dict(os.environ, CB_ENDPOINTS="localhost:" + ENDPOINTS[mode])
    with log.open("x") as output:
        subprocess.run(["timeout", "-k", "30s", "1200s", "bash", RUNNER, mode, str(rows)],
                       env=env, stdout=output, stderr=subprocess.STDOUT, check=True)
    after = counters(label + "-after", mode)
    text = log.read_text()
    directory = Path(re.search(r"^Run directory: (.+)$", text, re.M)[1])
    row = dict(phase=phase, rows=rows, pair=pair, order=order, mode=mode, run=directory.name)
    row.update(json.loads((directory / "metrics.json").read_text()))
    for marker in ("DATA", "READ", "PLACEMENT", "CLEANUP"):
        if marker + " PASS" not in text:
            raise ValueError(f"{log} lacks {marker} PASS")
    for name, key in (("action_ms", "actionMs"), ("client_cv_bytes", "clientCvBytes"),
                      ("cleanup_ms", "waitMs")):
        row[name] = int(re.search(key + r"=(\d+)", text)[1])
    for key in ("HdfsFlushSize", "HdfsFlushCount", "LocalFlushSize", "LocalFlushCount",
                "fuse_read_bytes", "fuse_write_bytes"):
        row[key] = after.get(key, 0) - before.get(key, 0)
    check_path(row)
    return row


def main():
    smoke = sys.argv[1] == "smoke"
    sizes = [1000000] if smoke else [int(sys.argv[2])] if len(sys.argv) > 2 else [4000000, 32000000]
    with open("results.csv", "x", newline="") as output:
        writer = None
        for rows in sizes:
            jobs = {"remote": [], "fuse": []}
            for pair in ([1] if smoke else range(7)):
                phase = "smoke" if smoke else "warmup" if pair == 0 else "bench"
                modes = ("remote", "fuse") if pair % 2 else ("fuse", "remote")
                for order, mode in enumerate(modes, 1):
                    row = run(phase, rows, pair, order, mode)
                    if writer is None:
                        writer = csv.DictWriter(output, fieldnames=list(row))
                        writer.writeheader()
                    writer.writerow(row)
                    output.flush()
                    if phase == "bench":
                        jobs[mode].append(row["job_ms"])
            if not smoke:
                for mode, times in jobs.items():
                    print(f"{rows} rows, {mode}: median {median(times)} ms, "
                          f"range {min(times)}–{max(times)} ms, n={len(times)}")


if __name__ == "__main__":
    main()
