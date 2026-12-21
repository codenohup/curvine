// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import java.io.FileNotFoundException;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.StorageStatistics;
import org.apache.spark.SparkEnv;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import static org.apache.spark.sql.functions.*;

/** Local Spark 3.5 integration test. Keep Curvine and Celeborn off the compile classpath. */
public final class CelebornShuffle {
    private static final String CLIENT = "io.curvine.CurvineFileSystem";
    private static final int PART = 1024 * 1024;

    private static void check(boolean ok, String message) {
        if (!ok) {
            throw new IllegalStateException(message);
        }
    }

    private static FileSystem open(Path path) throws Exception {
        Configuration conf = new Configuration();
        conf.set("fs.cv.impl", CLIENT);
        conf.set("fs.cv.default.master_addrs", System.getenv("CV_MASTERS"));
        conf.setInt("fs.cv.replicas", 1);
        FileSystem fs = FileSystem.newInstance(path.toUri(), conf);
        check(CLIENT.equals(fs.getClass().getName()), "Wrong filesystem " + fs.getClass());
        return fs;
    }

    // local[4] runs the Spark client and all tasks in one JVM. Measure before the
    // test itself opens Curvine to check placement. Inputs come from spark.range.
    private static long curvineBytesRead() {
        StorageStatistics stats = FileSystem.getGlobalStorageStatistics().get("cv");
        return stats == null ? 0 : stats.getLong("bytesRead");
    }

    private static void probe(boolean write, String id) throws Exception {
        Path path = new Path("cv://default/cv785-probe/" + UUID.fromString(id));
        System.out.println("probe=" + path);
        byte[] data = new byte[3 * PART];
        new Random(785).nextBytes(data);
        try (FileSystem fs = open(path)) {
            if (write) {
                // Match TierWriter.createFile and HdfsFlushTask with stream reuse disabled.
                fs.mkdirs(path.getParent());
                fs.create(path, false).close();
                check(fs.getFileStatus(path).getLen() == 0, "Expected empty file");
                for (int offset = 0; offset < data.length; offset += PART) {
                    try (FSDataOutputStream out = fs.append(path, 256 * 1024)) {
                        out.write(data, offset, PART);
                    }
                    check(fs.getFileStatus(path).getLen() == offset + PART,
                            "Wrong length after append at " + offset);
                }
                return;
            }
            check(fs.getFileStatus(path).getLen() == data.length, "Wrong length in reader");
            try (FSDataInputStream in = fs.open(path)) {
                byte[] back = new byte[data.length];
                in.readFully(0, back);
                check(Arrays.equals(data, back), "Full read mismatch");
                byte[] slice = new byte[64];
                in.readFully(PART - 32, slice);
                check(Arrays.equals(Arrays.copyOfRange(data, PART - 32, PART + 32), slice),
                        "Positioned read across append boundary failed");
                check(in.getPos() == 0, "Positioned read moved the cursor");
                in.seek(2 * PART - 1);
                check(in.read() == (data[2 * PART - 1] & 255)
                        && in.read() == (data[2 * PART] & 255), "Seek across append boundary failed");
            }
            check(fs.delete(path, false) && !fs.exists(path), "Probe file still visible");
            System.out.println("PROBE PASS bytes=" + data.length);
        }
    }

    private static void verifyPlacement(Path appDir, boolean remote) throws Exception {
        // Query Curvine directly even for FUSE. A regular local directory can mask a failed mount.
        try (FileSystem fs = open(appDir)) {
            for (FileStatus shuffle : fs.listStatus(appDir)) {
                if (!shuffle.isDirectory()) {
                    continue;
                }
                for (FileStatus file : fs.listStatus(shuffle.getPath())) {
                    Path path = file.getPath();
                    // PartitionLocation.getFileName() is <id>-<epoch>-<mode>.
                    if (!file.isFile() || file.getLen() == 0
                            || !path.getName().matches("[0-9]+-[0-9]+-[0-9]+")) {
                        continue;
                    }
                    if (remote) {
                        Path index = path.suffix(".index");
                        check(fs.getFileStatus(index).getLen() > 0, "Empty index " + index);
                    }
                    System.out.println("PLACEMENT PASS file=" + path + " bytes=" + file.getLen());
                    return;
                }
            }
            throw new IllegalStateException("No shuffle data in " + appDir);
        }
    }

    private static void verifyCleanup(Path appDir, boolean remote) throws Exception {
        long start = System.nanoTime();
        try (FileSystem fs = open(appDir)) {
            while (fs.exists(appDir)) {
                // The local disk cleaner removes shuffle subdirectories first. Its separate
                // application directory sweep may leave an empty parent until the next cycle.
                if (!remote) {
                    try {
                        if (fs.listStatus(appDir).length == 0) {
                            break;
                        }
                    } catch (FileNotFoundException removed) {
                        break;
                    }
                }
                check(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(90),
                        "Application directory still present after 90s: " + appDir);
                Thread.sleep(1000);
            }
        }
        System.out.println("CLEANUP PASS path=" + appDir + " waitMs="
                + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
    }

    private static void runQuery(SparkSession spark, long n) {
        Dataset<Row> query = spark.range(0, n, 1, 8).repartition(32, col("id"))
                .groupBy(expr("id % 97").alias("k"))
                .agg(count("*"), sum("id"), countDistinct("id"), min("id"), max("id"));
        query.explain();
        long start = System.nanoTime();
        List<Row> rows = query.collectAsList();
        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        boolean[] seen = new boolean[97];
        long total = 0;
        for (Row row : rows) {
            int key = (int) row.getLong(0);
            check(key >= 0 && key < 97 && !seen[key], "Duplicate or invalid key " + key);
            seen[key] = true;
            long count = (n - 1 - key) / 97 + 1;
            long last = key + 97 * (count - 1);
            long sum = (key + last) * count / 2;
            check(row.getLong(1) == count && row.getLong(2) == sum && row.getLong(3) == count
                    && row.getLong(4) == key && row.getLong(5) == last, "Bad group " + row);
            total += row.getLong(2);
        }
        check(rows.size() == 97 && total == n * (n - 1) / 2, "Wrong totals");
        System.out.printf("DATA PASS rows=%d groups=97 sum=%d actionMs=%d%n", n, total, elapsed);
    }

    public static void main(String[] args) throws Exception {
        String mode = args[0];
        if (mode.equals("write") || mode.equals("read")) {
            probe(mode.equals("write"), args[1]);
            return;
        }
        long rows = Long.parseLong(args[1]);
        check(rows >= 97 && rows <= 1_000_000_000L, "Expected 97 to 1 billion rows");
        boolean remote = mode.equals("remote");
        Path appDir = null;
        SparkSession spark = SparkSession.builder().appName("curvine-" + mode).getOrCreate();
        try {
            String app = spark.sparkContext().applicationId();
            String manager = SparkEnv.get().shuffleManager().getClass().getName();
            System.out.println("mode=" + mode + " app=" + app + " manager=" + manager);
            if (mode.equals("control")) {
                check(manager.equals("org.apache.spark.shuffle.sort.SortShuffleManager"), manager);
            } else {
                check(manager.equals("org.apache.spark.shuffle.celeborn.SparkShuffleManager"), manager);
                String base = remote ? "cv785-remote" : "cv785-fuse";
                appDir = new Path("cv://default/" + base + "/celeborn-worker/shuffle_data/" + app);
            }
            long before = curvineBytesRead();
            runQuery(spark, rows);
            if (appDir != null) {
                long bytes = curvineBytesRead() - before;
                check(remote ? bytes > 0 : bytes == 0, "Unexpected cv:// bytes read: " + bytes);
                System.out.println("READ PASS mode=" + mode + " clientCvBytes=" + bytes);
                verifyPlacement(appDir, remote);
            }
        } finally {
            spark.stop();
        }
        if (appDir != null) {
            verifyCleanup(appDir, remote);
        }
    }
}
