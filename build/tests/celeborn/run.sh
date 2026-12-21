#!/usr/bin/env bash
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

# Submit to existing, isolated services. No service restart or configuration changes.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
mode=${1:-}
case "$mode" in
  control|probe|remote|fuse) ;;
  *) echo "Usage: bash run.sh {control|probe|remote|fuse} [rows]" >&2; exit 2 ;;
esac
: "${SPARK_HOME:?Set SPARK_HOME to Spark 3.5.x with Scala 2.12}"
: "${JAVA_HOME:?Set JAVA_HOME to JDK 17}"
export PATH="$JAVA_HOME/bin:$PATH"
export CV_MASTERS=${CV_MASTERS:-localhost:8995}
shopt -s nullglob
single_jar() {
  if [[ $# -ne 1 || ! -r "$1" ]]; then
    echo "Expected exactly one matching jar, found $# ($*)" >&2
    return 1
  fi
  printf '%s\n' "$1"
}
single_jar "$SPARK_HOME"/jars/spark-core_2.12-3.5.*.jar >/dev/null
if [[ "$mode" != control ]]; then
  : "${CURVINE_HOME:?Set CURVINE_HOME to Curvine build/dist}"
  cv_jar=$(single_jar "$CURVINE_HOME"/lib/curvine-hadoop-*-client.jar)
fi
if [[ "$mode" == remote || "$mode" == fuse ]]; then
  : "${CELEBORN_HOME:?Set CELEBORN_HOME to Celeborn dist}"
  cb_jar=$(single_jar "$CELEBORN_HOME"/spark/celeborn-client-spark-3-shaded_2.12-*.jar)
fi
if [[ "$mode" == fuse ]]; then
  mount_dir=${CV_FUSE_MOUNT:-/curvine-fuse}
  if ! command -v findmnt >/dev/null || ! findmnt -n -M "$mount_dir" -o FSTYPE | grep -Eq '^fuse(\.|$)'; then
    echo "Expected a Linux FUSE mount at $mount_dir (requires findmnt)" >&2
    exit 1
  fi
fi
out_root=${CV785_OUT:-${TMPDIR:-/tmp}/curvine-celeborn}
mkdir -p "$out_root"
out=$(mktemp -d "$out_root/$mode.XXXXXXXX")
cd "$out"
out=$(pwd -P)
echo "Run directory: $out"
mkdir classes events
javac -proc:none -cp "$SPARK_HOME/jars/*" -d classes "$here/CelebornShuffle.java"
jar cf shuffle.jar -C classes .
if [[ "$mode" == probe ]]; then
  id=$(python3 -c 'import uuid; print(uuid.uuid4())')
  for action in write read; do
    java --add-opens=java.base/java.nio=ALL-UNNAMED \
      -cp "shuffle.jar:$SPARK_HOME/jars/*:$cv_jar" CelebornShuffle "$action" "$id" 2>&1 | tee -a run.log
  done
  exit 0
fi

args=(--master 'local[4]' --class CelebornShuffle --driver-memory "${SPARK_DRIVER_MEMORY:-2g}"
      --conf spark.sql.adaptive.enabled=false --conf spark.sql.shuffle.partitions=32
      --conf spark.dynamicAllocation.enabled=false --conf spark.shuffle.service.enabled=false
      --conf spark.serializer=org.apache.spark.serializer.KryoSerializer
      --conf spark.eventLog.compress=false --conf spark.eventLog.rolling.enabled=false
      --conf spark.eventLog.enabled=true --conf "spark.eventLog.dir=file://$out/events")
if [[ "$mode" == control ]]; then
  args+=(--conf spark.shuffle.manager=sort)
else
  args+=(--driver-class-path "$cb_jar:$cv_jar"
         --conf spark.shuffle.manager=org.apache.spark.shuffle.celeborn.SparkShuffleManager
         --conf "spark.celeborn.master.endpoints=${CB_ENDPOINTS:-localhost:9097}"
         --conf spark.celeborn.client.spark.shuffle.fallback.policy=NEVER
         --conf spark.celeborn.client.push.replicate.enabled=false
         --conf spark.celeborn.client.readLocalShuffleFile.enabled=false
         --conf spark.celeborn.client.application.uuidSuffix.enabled=false)
  if [[ "$mode" == remote ]]; then
    args+=(--conf spark.celeborn.storage.availableTypes=HDFS
           --conf spark.celeborn.storage.hdfs.dir=cv://default/cv785-remote
           --conf spark.celeborn.hadoop.fs.cv.impl=io.curvine.CurvineFileSystem
           --conf "spark.celeborn.hadoop.fs.cv.default.master_addrs=$CV_MASTERS"
           --conf spark.celeborn.hadoop.fs.cv.replicas=1)
  else
    args+=(--conf spark.celeborn.storage.availableTypes=HDD)
  fi
fi
"$SPARK_HOME/bin/spark-submit" "${args[@]}" shuffle.jar "$mode" "${2:-1000000}" 2>&1 | tee run.log
python3 "$here/event_summary.py" "$out" | tee metrics.json
