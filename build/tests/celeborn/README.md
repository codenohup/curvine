# Spark shuffle on Curvine through Apache Celeborn

Run this smoke test in an isolated single-node environment with Spark 3.5.x
(Scala 2.12, Hadoop 3), JDK 17, Bash and Python 3. Use absolute paths for
`SPARK_HOME`, `JAVA_HOME`, `CURVINE_HOME` (Curvine build/dist) and
`CELEBORN_HOME` (Celeborn dist built with `-Pspark-3.5`). Run the commands from
this directory. The runner uses `local[4]` and leaves each run's logs and
metrics in a new directory under `$CV785_OUT` or the system temporary directory.

## Build and compare on one Linux host

For Apple Silicon, build and run both projects inside the same ARM64 Linux VM
with `/dev/fuse` (for example, 8 vCPUs and 24 GiB RAM). Use fresh sibling
checkouts named `curvine` and `celeborn`. Install the Curvine build dependencies
including Rust, protoc and libfuse3 development headers, Maven 3.9+, JDKs 8
and 17, and a Spark 3.5.x distribution for Scala 2.12. Set `JAVA8_HOME`,
`JAVA17_HOME` and `SPARK_HOME` to their absolute paths.

From the parent directory of both checkouts, build only the needed components.
Both builds replace their distribution directories.

```bash
(export JAVA_HOME="$JAVA8_HOME" PATH="$JAVA8_HOME/bin:$PATH"
 make -C curvine build ARGS='-p server -p cli -p fuse -p java') &&
(cd celeborn && JAVA_HOME="$JAVA17_HOME" PATH="$JAVA17_HOME/bin:$PATH" \
  ./build/make-distribution.sh -Pspark-3.5)
```

Run the following in a dedicated VM with trusted build artifacts. The script
starts local services in private network and mount namespaces and stops them
on exit. It needs root there for FUSE and `unshare`, plus `ip`, `findmnt`,
`curl`, GNU `timeout` and Python 3. Use the same parent directory.

```bash
compare_shuffle() {
  sudo env JAVA_HOME="$JAVA17_HOME" SPARK_HOME="$SPARK_HOME" \
    CURVINE_HOME="$PWD/curvine/build/dist" CELEBORN_HOME="$PWD/celeborn/dist" \
    unshare -mn bash curvine/build/tests/celeborn/compare.sh "$@"
}
compare_shuffle smoke && compare_shuffle bench
```

The smoke test checks Spark, the SDK and both storage modes with one million
rows. The benchmark runs 4 million and 32 million rows by default. Use
`compare_shuffle bench 32000000` for a single size. Each size gets one warmup
per mode followed by six pairs with alternating order. Both modes use a
6 GiB driver heap. The script prints the median and range of Spark job times.

Keep `results.csv` (filter on `phase=bench`), `logs/` and `runs/` under the
printed results directory. The output is owned by root. Check the worker
flush deltas, FUSE counters and Spark disk spill bytes before interpreting
timings. Remove that run's directory after saving the results. No system
cache reset is performed. For an existing cluster use the manual steps below.

## Check storage before starting Celeborn

1. Run `bash run.sh control` to check Spark's built-in sort shuffle.
2. Start a dedicated Curvine master and worker with the matching Java SDK
   and JNI library. Wait for `"$CURVINE_HOME/bin/cv" report` to show a live
   worker with nonzero allocatable capacity before writing.
3. Run `bash run.sh probe`. One JVM closes an empty file and appends three
   1 MiB chunks. A second JVM checks length, contents, positioned reads and
   seek across append boundaries. It removes only the verified probe file.
   On failure, inspect the printed `probe=` path and the run log.

## Use Curvine as the remote filesystem

Use a fresh Celeborn installation. Reserve `/cv785-remote` on Curvine for
this test. Celeborn can delete expired application directories below it.
The sample uses one replica and the `default` cluster alias. If the local
endpoints differ, update the service configuration and set `CV_MASTERS`
(default `localhost:8995`) and `CB_ENDPOINTS` (default `localhost:9097`).

```bash
cp "$CURVINE_HOME"/lib/curvine-hadoop-*-client.jar "$CELEBORN_HOME/master-jars/"
cp "$CURVINE_HOME"/lib/curvine-hadoop-*-client.jar "$CELEBORN_HOME/worker-jars/"
cp celeborn-remote.conf "$CELEBORN_HOME/conf/celeborn-defaults.conf"
"$CELEBORN_HOME/sbin/start-master.sh"
"$CELEBORN_HOME/sbin/start-worker.sh"
# Wait for the worker to register and advertise HDFS slots.
bash run.sh remote 1000000
```

The HDFS tier resolves `cv://default` through Hadoop's FileSystem API.
The worker writes partitions and indexes. The Spark client uses
`DfsPartitionReader` to fetch them directly. The master removes expired
application directories. All three processes need the Curvine client jar
and a matching native library, bundled or on `java.library.path`.

## Compare a Linux FUSE mount

Stop the test worker and master. Mount the same Curvine cluster at
`/curvine-fuse`. Verify it with `findmnt -T /curvine-fuse` before creating
`/curvine-fuse/cv785-fuse`. Confirm that `cv fs ls /cv785-fuse` sees the
directory and the worker has write access. Install `celeborn-fuse.conf`
as `celeborn-defaults.conf`, restart both services and run `bash run.sh fuse`.
This mode reads via the worker. The driver uses the SDK after the timed query
to check placement independently of the mount.

## Interpret a run

Expect 97 groups and a sum of 499999500000 for one million rows. Both
Celeborn modes disable Spark fallback and check a nonempty partition for
the current application on Curvine. Remote mode also checks its index.
On shutdown the test waits up to 90 seconds for the remote application
directory or the FUSE shuffle subdirectories to disappear. This checks
namespace cleanup only. A timeout leaves the files for investigation.

Check `run.log` for `DATA PASS`, `READ PASS`, `PLACEMENT PASS` and `CLEANUP PASS`, and
`metrics.json` for completed jobs and nonzero shuffle reads and writes.
The test measures Hadoop's `cv` bytes read in the local Spark JVM before
checking placement. Expect positive bytes (including indexes) in remote
mode and zero in FUSE mode. This check assumes the driver and executor
share a JVM and that the generated input never reads from Curvine.

Collect worker flush counters and client logs for comparison. Increase
the row count to exercise multiple flushes per partition. The two paths
have different readers, so their elapsed times include more than FUSE costs.
Stop the dedicated worker and master before unmounting or stopping Curvine.
