/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hudi.functional;

import org.apache.hudi.DataSourceWriteOptions;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.config.HoodieCompactionConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.apache.hudi.testutils.HoodieClientTestUtils;

import org.apache.hadoop.conf.Configuration;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.File;
import java.io.IOException;
import java.io.ObjectStreamClass;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.CodeSource;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Writes and reads a Hudi table on a Spark {@code local-cluster} master, so every task runs in a
 * separate executor JVM: closures, broadcasts and Kryo-serialized records cross a process boundary,
 * and executors start without the driver's static state. {@code local[N]} runs tasks in the driver
 * JVM, where a broadcast value is the driver's own object and is never deserialized.
 */
@Tag("distributed")
class TestLocalClusterWriteRead {

  private static final String MASTER = System.getProperty("hudi.test.distributed.master", "local-cluster[2,1,1024]");
  private static final int NUM_EXECUTORS = 2;
  private static final StructType SCHEMA = new StructType(new StructField[] {
      DataTypes.createStructField("key", DataTypes.StringType, false),
      DataTypes.createStructField("part", DataTypes.StringType, false),
      DataTypes.createStructField("ts", DataTypes.LongType, false),
      DataTypes.createStructField("val", DataTypes.StringType, true)});

  @TempDir
  static Path tempDir;

  private static SparkSession spark;
  private static File sparkHome;
  private static final Map<String, String> SAVED_PROPS = new HashMap<>();
  /** Classes whose jar and serialVersionUID must be the same in the driver and every executor. */
  private static final List<String> PROBE_CLASSES = Arrays.asList(
      "org.apache.spark.sql.execution.datasources.SparkColumnarFileReader",
      "org.apache.spark.HoodieSparkKryoRegistrar",
      "org.apache.hudi.config.HoodieWriteConfig",
      "org.apache.spark.SparkContext",
      "scala.collection.immutable.List");

  @BeforeAll
  static void startCluster() throws Exception {
    SparkConf conf = HoodieClientTestUtils.getSparkConfForTest(TestLocalClusterWriteRead.class.getSimpleName())
        .setMaster(MASTER);
    if (isLocalCluster()) {
      // local-cluster starts each executor with SparkHome/bin-free java + classpath. With spark.testing,
      // the Worker takes its home from spark.test.home (ignoring an exported SPARK_HOME) and passes the
      // driver's java.class.path to executors. An empty jars/ dir satisfies the launcher's jars lookup.
      sparkHome = tempDir.resolve("spark-home").toFile();
      Files.createDirectories(sparkHome.toPath().resolve("jars"));
      setSystemProperty("spark.testing", "true");
      setSystemProperty("spark.test.home", sparkHome.getAbsolutePath());
      String scalaVersion = scala.util.Properties.versionNumberString();
      conf.set("spark.executorEnv.SPARK_SCALA_VERSION", scalaVersion.substring(0, scalaVersion.lastIndexOf('.')))
          // surefire runs tests in an isolated class loader; its test class path is the one executors need
          .set("spark.executor.extraClassPath", System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")))
          .set("spark.executor.memory", "1g");
      // A coverage agent on the driver alone changes the computed serialVersionUID of instrumented
      // Serializable classes, so executors reject what the driver serializes. Instrument executors the same way.
      ManagementFactory.getRuntimeMXBean().getInputArguments().stream()
          .filter(arg -> arg.startsWith("-javaagent:") && arg.contains("jacoco"))
          .findFirst()
          .ifPresent(agent -> conf.set("spark.executor.extraJavaOptions", agent));
    }
    spark = SparkSession.builder().config(conf).getOrCreate();
    if (isLocalCluster()) {
      long deadline = System.currentTimeMillis() + 120_000;
      while (spark.sparkContext().getExecutorMemoryStatus().size() < NUM_EXECUTORS + 1) {
        if (System.currentTimeMillis() > deadline) {
          throw new IllegalStateException("executors did not register\n" + executorLogs());
        }
        Thread.sleep(200);
      }
    }
  }

  @AfterAll
  static void stopCluster() {
    if (spark != null) {
      spark.stop();
      spark = null;
    }
    SAVED_PROPS.forEach((k, v) -> {
      if (v == null) {
        System.clearProperty(k);
      } else {
        System.setProperty(k, v);
      }
    });
  }

  @ParameterizedTest
  @EnumSource(HoodieTableType.class)
  void testWriteAndReadAcrossExecutorJvms(HoodieTableType tableType) throws Throwable {
    try {
      runWriteAndRead(tableType);
    } catch (Throwable t) {
      System.err.println(executorLogs());
      throw t;
    }
  }

  private void runWriteAndRead(HoodieTableType tableType) {
    if (isLocalCluster()) {
      assertTasksRunOutsideDriver();
      assertExecutorsLoadDriverClasses();
    }
    String basePath = tempDir.resolve("table_" + tableType.name().toLowerCase()).toUri().toString();
    Map<String, Row> expected = new HashMap<>();

    List<Row> inserts = IntStream.range(0, 200).mapToObj(i -> row(i, 1L, "v1_" + i)).collect(Collectors.toList());
    write(basePath, tableType, inserts, DataSourceWriteOptions.INSERT_OPERATION_OPT_VAL(), SaveMode.Overwrite);
    inserts.forEach(r -> expected.put(r.getString(0), r));

    List<Row> upserts = Stream.concat(IntStream.range(0, 100).boxed(), IntStream.range(200, 250).boxed())
        .map(i -> row(i, 2L, "v2_" + i)).collect(Collectors.toList());
    write(basePath, tableType, upserts, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL(), SaveMode.Append);
    upserts.forEach(r -> expected.put(r.getString(0), r));

    List<Row> deletes = IntStream.range(0, 20).mapToObj(i -> row(i, 3L, null)).collect(Collectors.toList());
    write(basePath, tableType, deletes, DataSourceWriteOptions.DELETE_OPERATION_OPT_VAL(), SaveMode.Append);
    deletes.forEach(r -> expected.remove(r.getString(0)));

    HoodieTableMetaClient metaClient = HoodieTableMetaClient.builder()
        .setConf(new HadoopStorageConfiguration(new Configuration())).setBasePath(basePath).build();
    assertTrue(metaClient.getTableConfig().isMetadataTableAvailable(), "metadata table must be built on executors");
    if (tableType == HoodieTableType.MERGE_ON_READ) {
      assertFalse(metaClient.getActiveTimeline().filterCompletedInstants().getTimelineOfActions(
          new HashSet<>(Arrays.asList(HoodieTimeline.COMMIT_ACTION))).empty(), "inline compaction must have run");
    }

    Map<String, Row> actual = spark.read().format("hudi").option("hoodie.metadata.enable", "true").load(basePath)
        .select("key", "part", "ts", "val").collectAsList().stream()
        .collect(Collectors.toMap(r -> r.getString(0), r -> r));
    assertEquals(expected.size(), actual.size());
    assertEquals(new HashMap<>(expected), actual);
  }

  private static void write(String basePath, HoodieTableType tableType, List<Row> rows, String operation, SaveMode mode) {
    Dataset<Row> df = spark.createDataFrame(rows, SCHEMA).repartition(4);
    df.write().format("hudi")
        .option(HoodieWriteConfig.TBL_NAME.key(), "local_cluster_" + tableType.name().toLowerCase())
        .option(DataSourceWriteOptions.TABLE_TYPE().key(), tableType.name())
        .option(DataSourceWriteOptions.OPERATION().key(), operation)
        .option(DataSourceWriteOptions.RECORDKEY_FIELD().key(), "key")
        .option(DataSourceWriteOptions.PARTITIONPATH_FIELD().key(), "part")
        .option(HoodieTableConfig.ORDERING_FIELDS.key(), "ts")
        .option("hoodie.metadata.enable", "true")
        .option(HoodieCompactionConfig.INLINE_COMPACT.key(), String.valueOf(tableType == HoodieTableType.MERGE_ON_READ))
        .option(HoodieCompactionConfig.INLINE_COMPACT_NUM_DELTA_COMMITS.key(), "2")
        .option("hoodie.insert.shuffle.parallelism", "4")
        .option("hoodie.upsert.shuffle.parallelism", "4")
        .option("hoodie.delete.shuffle.parallelism", "4")
        .mode(mode)
        .save(basePath);
  }

  private static Row row(int i, long ts, String val) {
    return RowFactory.create(String.format("k%03d", i), "p" + (i % 4), ts, val);
  }

  /** Every task of this cluster runs in one of the executor JVMs, none in the driver. */
  private static void assertTasksRunOutsideDriver() {
    long driverPid = ProcessHandle.current().pid();
    List<Long> pids = new JavaSparkContext(spark.sparkContext())
        .parallelize(IntStream.range(0, 32).boxed().collect(Collectors.toList()), 32)
        .map(i -> ProcessHandle.current().pid())
        .collect();
    Set<Long> distinct = new HashSet<>(pids);
    assertFalse(distinct.contains(driverPid), "a task ran in the driver JVM");
    assertEquals(NUM_EXECUTORS, distinct.size(), "tasks must spread over both executor JVMs: " + distinct);
  }

  /** Executors must resolve each probe class from the same jar, with the same serialVersionUID, as the driver. */
  private static void assertExecutorsLoadDriverClasses() {
    Set<String> driver = PROBE_CLASSES.stream().map(TestLocalClusterWriteRead::describeClass).collect(Collectors.toSet());
    Set<String> executors = new HashSet<>(new JavaSparkContext(spark.sparkContext())
        .parallelize(IntStream.range(0, 8).boxed().collect(Collectors.toList()), 8)
        .flatMap(i -> PROBE_CLASSES.stream().map(TestLocalClusterWriteRead::describeClass).iterator())
        .distinct()
        .collect());
    assertEquals(driver, executors, "executors load different classes than the driver");
  }

  private static String describeClass(String name) {
    try {
      ClassLoader loader = Thread.currentThread().getContextClassLoader() != null
          ? Thread.currentThread().getContextClassLoader() : TestLocalClusterWriteRead.class.getClassLoader();
      Class<?> clazz = Class.forName(name, false, loader);
      CodeSource source = clazz.getProtectionDomain().getCodeSource();
      ObjectStreamClass osc = ObjectStreamClass.lookup(clazz);
      return name + " from " + (source == null ? "<bootstrap>" : source.getLocation())
          + " suid=" + (osc == null ? "n/a" : osc.getSerialVersionUID());
    } catch (ClassNotFoundException e) {
      return name + " not found";
    }
  }

  private static boolean isLocalCluster() {
    return MASTER.startsWith("local-cluster");
  }

  private static void setSystemProperty(String key, String value) {
    SAVED_PROPS.putIfAbsent(key, System.getProperty(key));
    System.setProperty(key, value);
  }

  /** Executor stderr lives under {@code <spark.test.home>/work/<app>/<executor>/stderr}. */
  private static String executorLogs() {
    if (sparkHome == null) {
      return "";
    }
    StringBuilder sb = new StringBuilder();
    try (Stream<Path> files = Files.walk(sparkHome.toPath().resolve("work"))) {
      for (Path p : files.filter(f -> f.getFileName().toString().equals("stderr")).collect(Collectors.toList())) {
        List<String> lines = Files.readAllLines(p, StandardCharsets.UTF_8);
        sb.append("==== ").append(p).append('\n');
        new ArrayList<>(lines.subList(Math.max(0, lines.size() - 60), lines.size())).forEach(l -> sb.append(l).append('\n'));
      }
    } catch (IOException e) {
      sb.append("cannot read executor logs: ").append(e);
    }
    return sb.toString();
  }
}
