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
import org.apache.hudi.common.model.HoodieFailedWritesCleaningPolicy;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.WriteConcurrencyMode;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.testutils.HoodieTestDataGenerator;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.config.HoodieLockConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieWriteConflictException;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.tableformat.TestTableFormat;
import org.apache.hudi.testutils.HoodieJavaClientTestHarness;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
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
 * computed against, which the write keeps in its commit metadata for the format's commit hook; and a commit the format
 * refuses as a conflict with another writer stays pending until a later write rolls it back as a failed write.
 */
public class TestHoodieJavaClientExternalChangesForTestFormat extends HoodieJavaClientTestHarness {
  private static final String BASE_STATE_KEY = "test-format.base-state";
  private static final int HEARTBEAT_INTERVAL_MS = 1000;

  @Override
  protected void initMetaClient() throws IOException {
    if (basePath == null) {
      initPath();
    }
    storageConf.set(HoodieTableConfig.TABLE_FORMAT.key(), "test-format");
    storageConf.set(HoodieMetadataConfig.ENABLE.key(), "false");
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
