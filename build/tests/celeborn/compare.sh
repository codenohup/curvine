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

# Compare locally built distributions in a dedicated Linux VM.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
case "${1:-}" in
  smoke) [[ $# == 1 ]] || exit 2 ;;
  bench) [[ $# == 1 || ( $# == 2 && $2 =~ ^[1-9][0-9]{2,8}$ ) ]] || exit 2 ;;
  *) echo "Usage: bash compare.sh smoke | bench [rows]" >&2; exit 2 ;;
esac
: "${JAVA_HOME:?Set JAVA_HOME to JDK 17}" "${SPARK_HOME:?Set SPARK_HOME to Spark 3.5}"
: "${CURVINE_HOME:?Set CURVINE_HOME to build/dist}" "${CELEBORN_HOME:?Set CELEBORN_HOME to dist}"
[[ -c /dev/fuse && -x "$CURVINE_HOME/lib/curvine-fuse" && -x "$SPARK_HOME/bin/spark-submit" ]]
[[ -x "$CELEBORN_HOME/sbin/start-worker.sh" && -x "$JAVA_HOME/bin/java" ]]

# The caller runs this script in fresh network and mount namespaces.
for ns in net mnt; do
  if [[ /proc/self/ns/$ns -ef /proc/1/ns/$ns ]]; then
    echo "Use unshare -mn in a dedicated Linux VM (see README.md)" >&2
    exit 1
  fi
done
ip link set lo up
mount --make-rprivate /
D=$(mktemp -d /var/tmp/curvine-celeborn.XXXXXXXX)
echo "Results: $D"
cd "$D"
mkdir -p logs runs tmp cv/conf cb
templates="$CELEBORN_HOME/conf"
cp -r "$CELEBORN_HOME"/{bin,sbin} cb/
ln -s "$CELEBORN_HOME/spark" cb/spark
for role in master worker; do
  mkdir "cb/$role-jars"
  ln -s "$CELEBORN_HOME/$role-jars/"*.jar "cb/$role-jars/"
  ln -sf "$CURVINE_HOME/lib/"curvine-hadoop-*-client.jar "cb/$role-jars/"
done
ln -s "$CURVINE_HOME/lib" cv/lib
export CURVINE_HOME="$D/cv"
export CV_FUSE_MOUNT="$D/curvine-fuse"
export CURVINE_CONF_FILE="$D/cv/conf/curvine-cluster.toml"
sed "/^\[fuse\]/a mnt_path = \"$CV_FUSE_MOUNT\"" "$here/../../../etc/curvine-cluster.toml" > "$CURVINE_CONF_FILE"
export CELEBORN_HOME="$D/cb" CV785_OUT="$D/runs" TMPDIR="$D/tmp"
export CURVINE_MASTER_HOSTNAME=localhost CURVINE_WORKER_HOSTNAME=localhost CURVINE_CLIENT_HOSTNAME=localhost
export ORPC_BIND_HOSTNAME=127.0.0.1 CELEBORN_LOCAL_IP=127.0.0.1 CELEBORN_LOCAL_HOSTNAME=localhost
export SPARK_LOCAL_IP=127.0.0.1 SPARK_DRIVER_MEMORY=${SPARK_DRIVER_MEMORY:-6g}
export PATH="$JAVA_HOME/bin:$CURVINE_HOME/lib:$PATH"
export CV_MASTERS=localhost:8995
export JAVA_TOOL_OPTIONS="-XX:ActiveProcessorCount=4 -Djava.io.tmpdir=$D/tmp"
mkdir "$CV_FUSE_MOUNT"
pids=()
launch() {
  local label="$1"
  shift
  "$@" > "$D/logs/$label.out" 2>&1 &
  pids+=("$!")
}
stop_all() {
  set +e
  echo "Stopping test services"
  for ((i=${#pids[@]}-1; i>=0; i--)); do
    pid=${pids[i]}
    kill -TERM "$pid" 2>/dev/null
    for t in {1..60}; do kill -0 "$pid" 2>/dev/null || break; sleep 0.2; done
    if kill -0 "$pid" 2>/dev/null; then kill -KILL "$pid"; fi
    wait "$pid" 2>/dev/null
  done
  if findmnt -n -M "$CV_FUSE_MOUNT" > /dev/null; then umount "$CV_FUSE_MOUNT"; fi
  rmdir "$CV_FUSE_MOUNT"
}
trap stop_all EXIT
trap 'exit 130' HUP TERM INT
wait_until() {
  for t in {1..80}; do if "$@" >/dev/null 2>&1; then return 0; fi; sleep .5; done
  echo "Timeout: $*"; tail -n 6 "$D"/logs/*.out; exit 1
}
start_cb() {
  local mode=$1 base=$2 file
  export CELEBORN_CONF_DIR="$D/conf-$mode" CELEBORN_NO_DAEMONIZE=1
  mkdir -p "$CELEBORN_CONF_DIR"
  for file in log4j2.xml metrics.properties; do
    cp "$templates/$file.template" "$CELEBORN_CONF_DIR/$file"
  done
  sed "s/9097/${base}97/g; s|/curvine-fuse|$CV_FUSE_MOUNT|g" "$here/celeborn-$mode.conf" > "$CELEBORN_CONF_DIR/celeborn-defaults.conf"
  cat >> "$CELEBORN_CONF_DIR/celeborn-defaults.conf" <<CONF
celeborn.master.http.port ${base}98
celeborn.worker.http.port ${base}96
celeborn.master.heartbeat.worker.timeout 16s
CONF
  cat > "$CELEBORN_CONF_DIR/celeborn-env.sh" <<CONF
export CELEBORN_MASTER_MEMORY=768m
export CELEBORN_WORKER_MEMORY=2g
export CELEBORN_WORKER_OFFHEAP_MEMORY=2g
export CELEBORN_PID_DIR="$D/pids-$mode"
CONF
  export CELEBORN_LOG_DIR="$D/logs/$mode-master"
  launch "$mode-master" "$D/cb/sbin/start-master.sh"
  wait_until curl -fsS "http://localhost:${base}98/metrics/prometheus"
  export CELEBORN_LOG_DIR="$D/logs/$mode-worker"
  launch "$mode-worker" "$D/cb/sbin/start-worker.sh"
  wait_until grep -q 'Register worker successfully' "$CELEBORN_LOG_DIR/celeborn.log"
  wait_until curl -fsS "http://localhost:${base}96/metrics/prometheus"
  echo "Ready $mode"
}
cd "$D/cv"
launch cv-master curvine-server --service master --conf "$CURVINE_CONF_FILE"
wait_until bash -c 'exec 3<>/dev/tcp/127.0.0.1/8995'
launch cv-worker curvine-server --service worker --conf "$CURVINE_CONF_FILE"
wait_until bash -c 'curvine-cli report | grep -qE "allocatable_available:[ ]*[1-9]"'
curvine-cli report > "$D/logs/capacity.txt"
cat "$D/logs/capacity.txt"
launch cv-fuse curvine-fuse --conf "$CURVINE_CONF_FILE"
wait_until findmnt -M "$CV_FUSE_MOUNT"
findmnt -M "$CV_FUSE_MOUNT" > "$D/logs/mount.txt"
cat "$D/logs/mount.txt"
mkdir -p "$CV_FUSE_MOUNT/cv785-fuse"
printf 'mount-check' > "$CV_FUSE_MOUNT/cv785-fuse/verify-mount"
mv "$CV_FUSE_MOUNT/cv785-fuse"/{verify-mount,verify-read}
curvine-cli fs ls /cv785-fuse | tee "$D/logs/list-mounted.txt" | grep verify-read
test "$(cat "$CV_FUSE_MOUNT/cv785-fuse/verify-read")" = mount-check
rm "$CV_FUSE_MOUNT/cv785-fuse/verify-read"
cd "$D/cb"
start_cb fuse 91
start_cb remote 90
cd "$D"
echo "Lab ready"
if [[ $1 == smoke ]]; then
  bash "$here/run.sh" control 1000000 > logs/control.log 2>&1
  grep 'DATA PASS' logs/control.log
  bash "$here/run.sh" probe > logs/probe.log 2>&1
  grep 'PROBE PASS' logs/probe.log
fi
python3 -u "$here/measure.py" "$@"
for mode in remote fuse; do
  curvine-cli fs ls -R "/cv785-$mode" > "logs/$mode-final.txt"
  if grep -q '^-' "logs/$mode-final.txt"; then
    echo "Residual data found in /cv785-$mode"; exit 1
  fi
done
echo "Checks passed. Results in $D"
