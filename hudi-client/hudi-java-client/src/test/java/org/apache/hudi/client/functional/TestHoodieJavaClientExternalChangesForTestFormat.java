/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.client.functional;

import org.apache.hudi.client.HoodieJavaWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.client.transaction.lock.InProcessLockProvider;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieFailedWritesCleaningPolicy;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.WriteConcurrencyMode;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.view.SyncableFileSystemView;
import org.apache.hudi.common.testutils.HoodieTestDataGenerator;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.config.HoodieLockConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieException;
import org.apache.hudi.exception.HoodieWriteConflictException;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.tableformat.TestTableFormat;
import org.apache.hudi.testutils.HoodieJavaClientTestHarness;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A table format with other writers reports, at the start of each write, the state of its metadata the write is
 * computed against, which the write keeps in its commit metadata for the format's commit hook, and the changes the other
 * writers made, which the write client adopts as a commit of its own before the write starts. A commit the format
 * refuses as a conflict with another writer stays pending until a later write rolls it back as a failed write.
 */
public class TestHoodieJavaClientExternalChangesForTestFormat extends HoodieJavaClientTestHarness {
  private static final String BASE_STATE_KEY = "test-format.base-state";
  private static final int HEARTBEAT_INTERVAL_MS = 1000;
  private static final String PARTITION = HoodieTestDataGenerator.DEFAULT_FIRST_PARTITION_PATH;

  @Override
  protected void initMetaClient() throws IOException {
    if (basePath == null) {
      initPath();
    }
    storageConf.set(HoodieTableConfig.TABLE_FORMAT.key(), "test-format");
    Properties properties = new Properties();
    properties.setProperty(HoodieTableConfig.TABLE_FORMAT.key(), "test-format");
    metaClient = HoodieTestUtils.init(storageConf, basePath, HoodieTableType.COPY_ON_WRITE, properties);
  }

  @AfterEach
  void tearDownTestFormat() {
    TestTableFormat.tearDown();
  }

  @Test
  void baseStateOfEachWriteIsKeptInItsCommitMetadata() throws Exception {
    HoodieJavaWriteClient client = getHoodieWriteClient(writeConfig());
    TestTableFormat.setBaseState(basePath, Collections.singletonMap(BASE_STATE_KEY, "state-1"));
    String first = commitInserts(client, 10);
    TestTableFormat.setBaseState(basePath, Collections.singletonMap(BASE_STATE_KEY, "state-2"));
    String second = commitInserts(client, 10);
    TestTableFormat.setBaseState(basePath, Collections.emptyMap());
    String third = commitInserts(client, 10);

    assertEquals("state-1", extraMetadata(first).get(BASE_STATE_KEY));
    assertEquals("state-2", extraMetadata(second).get(BASE_STATE_KEY));
    assertFalse(extraMetadata(third).containsKey(BASE_STATE_KEY));
  }

  @Test
  void commitRefusedAsAConflictStaysPendingUntilAFollowingWriteRollsItBack() throws Exception {
    HoodieJavaWriteClient client = getHoodieWriteClient(writeConfig());
    String committed = commitInserts(client, 10);

    TestTableFormat.failNextCommitWithConflict(basePath);
    String refused = client.startCommit();
    List<WriteStatus> statuses = client.insert(inserts(refused, 10), refused);
    Exception failure = assertThrows(Exception.class, () -> client.commit(refused, statuses));
    assertTrue(hasCause(failure, HoodieWriteConflictException.class), failure.toString());

    HoodieTimeline afterConflict = metaClient.reloadActiveTimeline();
    assertTrue(afterConflict.filterInflightsAndRequested().containsInstant(refused),
        "the refused commit must be pending: " + afterConflict.getInstants());
    assertFalse(afterConflict.filterCompletedInstants().containsInstant(refused));

    // Under the lazy failed-writes policy the refused commit is rolled back once its heartbeat expires.
    Thread.sleep(3L * HEARTBEAT_INTERVAL_MS);
    String retried = commitInserts(client, 10);

    HoodieTimeline afterRetry = metaClient.reloadActiveTimeline();
    assertFalse(afterRetry.containsInstant(refused), "the refused commit must be rolled back");
    assertEquals(1, afterRetry.getRollbackTimeline().filterCompletedInstants().countInstants());
    assertEquals(Arrays.asList(committed, retried),
        afterRetry.getCommitsTimeline().filterCompletedInstants().getInstantsAsStream()
            .map(HoodieInstant::requestedTime).collect(Collectors.toList()));
    List<String> recorded = TestTableFormat.getRecordedInstants(basePath).stream()
        .map(HoodieInstant::requestedTime).collect(Collectors.toList());
    assertTrue(recorded.contains(retried) && !recorded.contains(refused), recorded.toString());
  }

  /**
   * The adopted records update two records of the table, delete one, insert two, and both delete and update one more,
   * as another writer's update does; the update wins. They are upserted as one commit before the write's own
   * instant. With the metadata table on, its own commits adopt nothing.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void writeAdoptsExternalChangesAsACommitBeforeItStarts(boolean metadataTable) throws Exception {
    HoodieJavaWriteClient client = getHoodieWriteClient(adoptionConfig(metadataTable));
    List<HoodieRecord> inserts = dataGen.generateInsertsForPartition("001", 5, PARTITION);
    String insertTime = write(client, inserts);

    List<HoodieRecord> external = new ArrayList<>(dataGen.generateUpdates("002", inserts.subList(0, 2)));
    external.add(dataGen.generateDeleteRecord(inserts.get(2)));
    external.add(dataGen.generateDeleteRecord(inserts.get(3)));
    external.addAll(dataGen.generateUpdates("002", inserts.subList(3, 4)));
    List<HoodieRecord> externalInserts = dataGen.generateInsertsForPartition("002", 2, PARTITION);
    external.addAll(externalInserts);
    TestTableFormat.setBaseState(basePath, Collections.singletonMap(BASE_STATE_KEY, "plan"));
    TestTableFormat.setExternalChanges(basePath, external);

    List<HoodieRecord> next = dataGen.generateInsertsForPartition("003", 1, PARTITION);
    String writeTime = write(client, next);

    List<String> adoptions = TestTableFormat.getAdoptionInstants(basePath);
    assertEquals(1, adoptions.size());
    String adoptionTime = adoptions.get(0);
    HoodieTimeline commits = metaClient.reloadActiveTimeline().getCommitsTimeline();
    assertEquals(Arrays.asList(insertTime, adoptionTime, writeTime),
        commits.filterCompletedInstants().getInstantsAsStream().map(HoodieInstant::requestedTime).collect(Collectors.toList()));
    assertTrue(commits.filterInflightsAndRequested().empty());
    assertEquals("7", extraMetadata(adoptionTime).get(TestTableFormat.ADOPTED_RECORD_COUNT));
    assertEquals("plan", extraMetadata(adoptionTime).get(BASE_STATE_KEY));
    assertEquals("plan", extraMetadata(writeTime).get(BASE_STATE_KEY));
    assertEquals(Arrays.asList(insertTime, adoptionTime, writeTime), TestTableFormat.getRecordedInstants(basePath).stream()
        .filter(instant -> instant.getAction().equals(HoodieTimeline.COMMIT_ACTION)).map(HoodieInstant::requestedTime)
        .collect(Collectors.toList()));

    Map<String, String> expected = new HashMap<>();
    inserts.forEach(record -> expected.put(record.getRecordKey(), "rider-001"));
    expected.put(inserts.get(0).getRecordKey(), "rider-002");
    expected.put(inserts.get(1).getRecordKey(), "rider-002");
    expected.remove(inserts.get(2).getRecordKey());
    expected.put(inserts.get(3).getRecordKey(), "rider-002");
    externalInserts.forEach(record -> expected.put(record.getRecordKey(), "rider-002"));
    next.forEach(record -> expected.put(record.getRecordKey(), "rider-003"));
    assertEquals(expected, readRiders());

    // The adopted changes are gone, so the next write adopts nothing
    write(client, dataGen.generateInsertsForPartition("004", 1, PARTITION));
    assertEquals(1, TestTableFormat.getAdoptionInstants(basePath).size());
  }

  /**
   * Two changes of another writer to one key are adopted as the later one, whatever order the engine reads the splits
   * in.
   */
  @Test
  void laterExternalChangeOfAKeyWins() throws Exception {
    HoodieJavaWriteClient client = getHoodieWriteClient(adoptionConfig(false));
    List<HoodieRecord> inserts = dataGen.generateInsertsForPartition("001", 2, PARTITION);
    write(client, inserts);
    List<HoodieRecord> external = new ArrayList<>(dataGen.generateUpdates("002", inserts.subList(0, 1)));
    external.addAll(dataGen.generateUpdates("003", inserts.subList(0, 1)));
    external.add(dataGen.generateDeleteRecord(inserts.get(1)));
    external.addAll(dataGen.generateUpdates("004", inserts.subList(1, 2)));
    external.addAll(dataGen.generateUpdates("005", inserts.subList(1, 2)));
    TestTableFormat.setExternalChanges(basePath, external);

    client.adoptExternalChanges();

    Map<String, String> riders = readRiders();
    assertEquals("rider-003", riders.get(inserts.get(0).getRecordKey()));
    assertEquals("rider-005", riders.get(inserts.get(1).getRecordKey()));
  }

  /**
   * An adoption that fails fails the write before it starts its instant.
   */
  @Test
  void failedAdoptionFailsTheWriteBeforeItStarts() throws Exception {
    HoodieJavaWriteClient client = getHoodieWriteClient(adoptionConfig(false));
    write(client, dataGen.generateInsertsForPartition("001", 2, PARTITION));
    TestTableFormat.setExternalChanges(basePath, null);

    HoodieException failure = assertThrows(HoodieException.class, client::startCommit);
    assertTrue(failure.getMessage().contains("cannot be adopted"), failure.getMessage());
    HoodieTimeline timeline = metaClient.reloadActiveTimeline();
    assertEquals(1, timeline.countInstants());
    assertTrue(timeline.filterInflightsAndRequested().empty());
  }

  /**
   * Scheduling a compaction or clustering adopts the external changes first, so that the plan sees them.
   */
  @Test
  void schedulingATableServiceAdoptsExternalChangesFirst() throws Exception {
    HoodieJavaWriteClient client = getHoodieWriteClient(adoptionConfig(false));
    List<HoodieRecord> inserts = dataGen.generateInsertsForPartition("001", 4, PARTITION);
    write(client, inserts);
    TestTableFormat.setExternalChanges(basePath,
        new ArrayList<>(dataGen.generateUpdates("002", inserts.subList(0, 1))));
    Option<String> clustering = client.scheduleClustering(Option.empty());
    List<String> adoptions = TestTableFormat.getAdoptionInstants(basePath);
    assertEquals(1, adoptions.size());
    assertTrue(!clustering.isPresent() || clustering.get().compareTo(adoptions.get(0)) > 0,
        "the plan must follow the adoption: " + clustering + " " + adoptions);
  }

  /**
   * Adopting on its own writes the adoption commit without a write, and returns nothing to adopt
   * once the changes are adopted.
   */
  @Test
  void adoptionRunsWithoutAWrite() throws Exception {
    HoodieJavaWriteClient client = getHoodieWriteClient(adoptionConfig(false));
    List<HoodieRecord> inserts = dataGen.generateInsertsForPartition("001", 3, PARTITION);
    write(client, inserts);
    assertFalse(client.adoptExternalChanges().isPresent());
    TestTableFormat.setExternalChanges(basePath, new ArrayList<>(dataGen.generateUpdates("002", inserts.subList(0, 1))));

    Option<String> adoption = client.adoptExternalChanges();

    assertTrue(adoption.isPresent());
    assertEquals(Collections.singletonList(adoption.get()), TestTableFormat.getAdoptionInstants(basePath));
    assertEquals("rider-002", readRiders().get(inserts.get(0).getRecordKey()));
    assertFalse(client.adoptExternalChanges().isPresent());
  }

  private HoodieWriteConfig adoptionConfig(boolean metadataTable) {
    return getConfigBuilder(HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA, HoodieIndex.IndexType.SIMPLE)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(metadataTable).build())
        .build();
  }

  private String write(HoodieJavaWriteClient client, List<HoodieRecord> records) {
    String instantTime = client.startCommit();
    List<WriteStatus> statuses = client.upsert(records, instantTime);
    assertTrue(client.commit(instantTime, statuses));
    return instantTime;
  }

  /**
   * The rider of each record of the table by record key, read from the latest base files.
   */
  private Map<String, String> readRiders() throws IOException {
    List<HoodieBaseFile> baseFiles;
    try (SyncableFileSystemView fsView = getFileSystemView(metaClient.reloadActiveTimeline())) {
      baseFiles = fsView.getLatestBaseFiles(PARTITION).collect(Collectors.toList());
    }
    Map<String, String> riders = new HashMap<>();
    for (HoodieBaseFile baseFile : baseFiles) {
      try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), new Path(baseFile.getPath()))
          .withConf(storageConf.unwrapAs(Configuration.class)).build()) {
        Group row;
        while ((row = reader.read()) != null) {
          riders.put(row.getString(HoodieRecord.RECORD_KEY_METADATA_FIELD, 0), row.getString("rider", 0));
        }
      }
    }
    return riders;
  }

  private HoodieWriteConfig writeConfig() {
    return getConfigBuilder(HoodieTestDataGenerator.TRIP_EXAMPLE_SCHEMA, HoodieIndex.IndexType.INMEMORY)
        .withMetadataConfig(HoodieMetadataConfig.newBuilder().enable(false).build())
        .withWriteConcurrencyMode(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL)
        .withCleanConfig(HoodieCleanConfig.newBuilder()
            .withFailedWritesCleaningPolicy(HoodieFailedWritesCleaningPolicy.LAZY).build())
        .withLockConfig(HoodieLockConfig.newBuilder().withLockProvider(InProcessLockProvider.class).build())
        .withHeartbeatIntervalInMs(HEARTBEAT_INTERVAL_MS)
        .withHeartbeatTolerableMisses(1)
        .build();
  }

  private String commitInserts(HoodieJavaWriteClient client, int count) {
    String instant = client.startCommit();
    List<WriteStatus> statuses = client.insert(inserts(instant, count), instant);
    assertTrue(client.commit(instant, statuses));
    return instant;
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private List<HoodieRecord> inserts(String instant, int count) {
    return (List) dataGen.generateInserts(instant, count);
  }

  private Map<String, String> extraMetadata(String instant) throws IOException {
    HoodieTimeline timeline = metaClient.reloadActiveTimeline();
    HoodieInstant completed = timeline.filterCompletedInstants().getInstantsAsStream()
        .filter(i -> i.requestedTime().equals(instant)).findFirst().get();
    return timeline.readCommitMetadata(completed).getExtraMetadata();
  }

  private static boolean hasCause(Throwable thrown, Class<? extends Throwable> type) {
    for (Throwable t = thrown; t != null; t = t.getCause() == t ? null : t.getCause()) {
      if (type.isInstance(t)) {
        return true;
      }
    }
    return false;
  }
}
