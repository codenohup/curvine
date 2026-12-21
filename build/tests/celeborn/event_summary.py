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

"""Summarize one completed Spark 3.5 event log from run.sh (all task attempts)."""
import json
import sys
from pathlib import Path

if len(sys.argv) != 2:
    sys.exit("Usage: python3 event_summary.py RUN_DIRECTORY")
logs = [p for p in (Path(sys.argv[1]) / "events").glob("local-*")
        if p.is_file() and not p.name.endswith(".inprogress")]
if len(logs) != 1:
    sys.exit("Expected one completed event log. Check run.log and the run directory.")
result = dict(app_id=None, tasks=0, failed_tasks=0, shuffle_write_bytes=0,
              shuffle_read_bytes=0, fetch_wait_ms=0, disk_spill_bytes=0, executor_cpu_ns=0)
ended = False
job_starts = {}
job_ends = {}
with logs[0].open(encoding="utf-8") as stream:
    for line in stream:
        event = json.loads(line)
        kind = event.get("Event")
        if kind == "SparkListenerApplicationStart":
            result["app_id"] = event["App ID"]
        elif kind == "SparkListenerApplicationEnd":
            ended = True
        elif kind == "SparkListenerJobStart":
            job_starts[event["Job ID"]] = event["Submission Time"]
        elif kind == "SparkListenerJobEnd":
            if event["Job Result"]["Result"] != "JobSucceeded":
                sys.exit(f"Spark job {event['Job ID']} failed")
            job_ends[event["Job ID"]] = event["Completion Time"]
        elif kind == "SparkListenerTaskEnd":
            result["tasks"] += 1
            if event["Task End Reason"]["Reason"] != "Success":
                result["failed_tasks"] += 1
            metrics = event.get("Task Metrics") or {}
            result["disk_spill_bytes"] += metrics.get("Disk Bytes Spilled", 0)
            result["executor_cpu_ns"] += metrics.get("Executor CPU Time", 0)
            read = metrics.get("Shuffle Read Metrics") or {}
            write = metrics.get("Shuffle Write Metrics") or {}
            result["shuffle_write_bytes"] += write.get("Shuffle Bytes Written", 0)
            result["shuffle_read_bytes"] += read.get("Local Bytes Read", 0) + read.get("Remote Bytes Read", 0)
            result["fetch_wait_ms"] += read.get("Fetch Wait Time", 0)
if not job_starts or job_starts.keys() != job_ends.keys():
    sys.exit("Missing or incomplete Spark jobs")
result["job_ms"] = max(job_ends.values()) - min(job_starts.values())
if not ended or not result["app_id"] or not result["tasks"]:
    sys.exit("Incomplete Spark event log")
if not result["shuffle_write_bytes"] or not result["shuffle_read_bytes"]:
    sys.exit("Missing Spark shuffle metrics. Inspect the plan, client reporting and storage evidence.")
print(json.dumps(result, indent=2))
