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

package org.apache.hudi.common.table.read;

import org.apache.hudi.common.avro.HoodieAvroReaderContext;
import org.apache.hudi.common.config.HoodieCommonConfig;
import org.apache.hudi.common.config.HoodieMemoryConfig;
import org.apache.hudi.common.config.RecordMergeMode;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.RecordContext;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieLogFile;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.schema.HoodieSchema;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HoodieLogBlockType;
import org.apache.hudi.common.testutils.HoodieCommonTestHarness;
import org.apache.hudi.common.testutils.HoodieTestTable;
import org.apache.hudi.common.testutils.HoodieTestUtils;
import org.apache.hudi.common.testutils.reader.HoodieFileSliceTestUtils;
import org.apache.hudi.common.util.HoodieStorageUtils;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.collection.ClosableIterator;
import org.apache.hudi.common.util.collection.ExternalSpillableMap;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StorageConfiguration;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.IndexedRecord;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;

import static org.apache.hudi.common.testutils.FileCreateUtilsLegacy.logFileName;
import static org.apache.hudi.common.testutils.HoodieTestUtils.DEFAULT_WRITE_TOKEN;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

/**
 * A projected merge-on-read of Avro log blocks decodes the log records with the requested fields plus the fields the
 * merge needs. With record positions in every log block, that leaves out the record key unless the read returns it;
 * without positions in some block the merge falls back to record keys, so the key is decoded. The merged rows are
 * the same either way, under commit-time and event-time ordering.
 */
class TestFileGroupReaderLogRecordKeyProjection extends HoodieCommonTestHarness {

  private static final String PARTITION_PATH = "p1";
  private static final String FILE_ID = "fg-1";
  private static final String SKIP_RECORD_KEY = "hoodie.merge.record.positions.skip.record.key";
  // _row_key at position 1, as HoodieFileSliceTestUtils writes positions and deletes by that field
  private static final HoodieSchema SCHEMA = HoodieSchema.parse("{\"type\": \"record\", \"name\": \"row\", \"fields\": ["
      + "{\"name\": \"timestamp\", \"type\": \"long\"},"
      + "{\"name\": \"_row_key\", \"type\": \"string\"},"
      + "{\"name\": \"partition_path\", \"type\": [\"null\", \"string\"], \"default\": null},"
      + "{\"name\": \"_hoodie_record_key\", \"type\": [\"null\", \"string\"], \"default\": null},"
      + "{\"name\": \"name\", \"type\": [\"null\", \"string\"], \"default\": null},"
      + "{\"name\": \"payload\", \"type\": [\"null\", \"string\"], \"default\": null}]}");
  private static final List<String> BASE_KEYS = Arrays.asList("k0", "k1", "k2", "k3", "k4", "k5");

  private RecordMergeMode mergeMode;

  @Override
  protected HoodieTableType getTableType() {
    return HoodieTableType.MERGE_ON_READ;
  }

  @Override
  protected void initMetaClient() throws java.io.IOException {
    Properties metaProps = new Properties();
    metaProps.setProperty(HoodieTableConfig.POPULATE_META_FIELDS.key(), "true");
    metaProps.setProperty(HoodieTableConfig.RECORDKEY_FIELDS.key(), "_row_key");
    metaProps.setProperty(HoodieTableConfig.RECORD_MERGE_MODE.key(), mergeMode.name());
    if (mergeMode == RecordMergeMode.EVENT_TIME_ORDERING) {
      metaProps.setProperty(HoodieTableConfig.ORDERING_FIELDS.key(), "timestamp");
    }
    metaClient = HoodieTestUtils.init(HoodieTestUtils.getDefaultStorageConf(), basePath, getTableType(), metaProps);
  }

  /**
   * Base rows k0..k5 at timestamp 1; log 002 updates k1 and k3 at timestamp 5; log 003 updates k3 at timestamp 2 and
   * k4 at timestamp 6, with or without record positions; log 004 deletes k5 at timestamp 7.
   */
  @ParameterizedTest
  @CsvSource({
      "COMMIT_TIME_ORDERING,true,false", "COMMIT_TIME_ORDERING,false,false", "COMMIT_TIME_ORDERING,true,true",
      "EVENT_TIME_ORDERING,true,false", "EVENT_TIME_ORDERING,false,false", "EVENT_TIME_ORDERING,true,true"})
  void testProjectedReadDecodesTheRecordKeyOnlyWhenNeeded(RecordMergeMode mergeMode, boolean positionsInEveryBlock,
                                                         boolean readRecordKey) throws Exception {
    this.mergeMode = mergeMode;
    initPath();
    initMetaClient();
    HoodieTestTable testTable = HoodieTestTable.of(metaClient);
    for (String instant : Arrays.asList("001", "002", "003", "004")) {
      testTable.addDeltaCommit(instant);
    }
    StorageConfiguration<?> storageConf = HoodieTestUtils.getDefaultStorageConf();
    HoodieStorage storage = HoodieStorageUtils.getStorage(basePath, storageConf);
    String partitionPath = basePath + "/" + PARTITION_PATH;
    new File(partitionPath).mkdirs();

    Map<String, Long> positions = new HashMap<>();
    for (int i = 0; i < BASE_KEYS.size(); i++) {
      positions.put(BASE_KEYS.get(i), (long) i);
    }
    String baseFile = partitionPath + "/" + FSUtils.makeBaseFileName("001", DEFAULT_WRITE_TOKEN, FILE_ID, ".parquet");
    HoodieFileSliceTestUtils.createBaseFile(baseFile, BASE_KEYS.stream().map(key -> row(key, 1L)).collect(Collectors.toList()), SCHEMA, "001");
    List<HoodieLogFile> logFiles = Arrays.asList(
        log(storage, partitionPath, "002", 1, Arrays.asList(row("k1", 5L), row("k3", 5L)), HoodieLogBlockType.AVRO_DATA_BLOCK, true, positions),
        log(storage, partitionPath, "003", 2, Arrays.asList(row("k3", 2L), row("k4", 6L)), HoodieLogBlockType.AVRO_DATA_BLOCK,
            positionsInEveryBlock, positions),
        log(storage, partitionPath, "004", 3, Collections.singletonList(row("k5", 7L)), HoodieLogBlockType.DELETE_BLOCK, true, positions));

    // Records the log records the data blocks decode, before the merge
    List<IndexedRecord> decoded = new ArrayList<>();
    HoodieAvroReaderContext readerContext = new HoodieAvroReaderContext(storageConf, metaClient.getTableConfig(), Option.empty(), Option.empty()) {
      {
        RecordContext<IndexedRecord> recording = spy(recordContext);
        doAnswer(invocation -> {
          IndexedRecord record = invocation.getArgument(0);
          decoded.add(record);
          return invocation.callRealMethod();
        }).when(recording).convertAvroRecord(any());
        recordContext = recording;
      }
    };
    HoodieSchema requestedSchema = project(readRecordKey
        ? Arrays.asList("timestamp", "name", HoodieRecord.RECORD_KEY_METADATA_FIELD) : Arrays.asList("timestamp", "name"));
    TypedProperties props = new TypedProperties();
    props.setProperty(HoodieMemoryConfig.SPILLABLE_MAP_BASE_PATH.key(), basePath + "/" + HoodieTableMetaClient.TEMPFOLDER_NAME);
    props.setProperty(HoodieCommonConfig.SPILLABLE_DISK_MAP_TYPE.key(), ExternalSpillableMap.DiskMapType.BITCASK.name());
    props.setProperty(SKIP_RECORD_KEY, "true");
    HoodieFileGroupReader<IndexedRecord> reader = HoodieFileGroupReader.<IndexedRecord>builder()
        .withReaderContext(readerContext)
        .withHoodieTableMetaClient(metaClient)
        .withLatestCommitTime("004")
        .withBaseFileOption(Option.of(new org.apache.hudi.common.model.HoodieBaseFile(baseFile)))
        .withLogFiles(logFiles.stream())
        .withPartitionPath(PARTITION_PATH)
        .withDataSchema(SCHEMA)
        .withRequestedSchema(requestedSchema)
        .withProps(props)
        .withShouldUseRecordPosition(true)
        .build();
    List<String> rows = new ArrayList<>();
    try (ClosableIterator<IndexedRecord> iterator = reader.getClosableIterator()) {
      while (iterator.hasNext()) {
        IndexedRecord row = iterator.next();
        assertEquals(requestedSchema.getFields().size(), row.getSchema().getFields().size());
        // name, timestamp and, when read, the record key
        rows.add(row.get(1) + "|" + row.get(0) + (readRecordKey ? "|" + row.get(2) : ""));
      }
    }
    Collections.sort(rows);
    List<String> expected = new ArrayList<>();
    for (String keyAndTimestamp : Arrays.asList("k0@1", "k1@5", "k2@1", mergeMode == RecordMergeMode.COMMIT_TIME_ORDERING ? "k3@2" : "k3@5", "k4@6")) {
      String key = keyAndTimestamp.substring(0, 2);
      expected.add("name." + keyAndTimestamp + "|" + keyAndTimestamp.substring(3) + (readRecordKey ? "|" + key : ""));
    }
    assertEquals(expected, rows);

    // The data blocks decode no field beyond the requested and merge fields, and the record key only when needed
    List<IndexedRecord> logRecords = decoded.stream().filter(record -> !Long.valueOf(1L).equals(record.get(0))).collect(Collectors.toList());
    assertEquals(4, logRecords.size());
    boolean keyNeeded = !positionsInEveryBlock || readRecordKey;
    for (IndexedRecord record : logRecords) {
      Schema decodedSchema = record.getSchema();
      assertNull(decodedSchema.getField("payload"), "payload is not decoded");
      assertNull(decodedSchema.getField("_row_key"), "_row_key is not decoded");
      Object key = record.get(decodedSchema.getField(HoodieRecord.RECORD_KEY_METADATA_FIELD).pos());
      if (keyNeeded) {
        assertNotNull(key, "the merge or the read needs the record key");
      } else {
        assertNull(key, "positions match the log records to base rows without the record key");
      }
    }
    assertFalse(logRecords.isEmpty());
  }

  private static HoodieLogFile log(HoodieStorage storage, String partitionPath, String instant, int version, List<IndexedRecord> records,
                                   HoodieLogBlockType blockType, boolean writePositions, Map<String, Long> positions) throws Exception {
    return HoodieFileSliceTestUtils.createLogFile(storage, partitionPath + "/" + logFileName(instant, FILE_ID, version), records, SCHEMA,
        FILE_ID, "001", instant, version, blockType, writePositions, positions);
  }

  private static IndexedRecord row(String key, long timestamp) {
    GenericData.Record record = new GenericData.Record(SCHEMA.toAvroSchema());
    record.put("timestamp", timestamp);
    record.put("_row_key", key);
    record.put("partition_path", PARTITION_PATH);
    record.put(HoodieRecord.RECORD_KEY_METADATA_FIELD, key);
    record.put("name", "name." + key + "@" + timestamp);
    record.put("payload", "payload of " + key + " at " + timestamp);
    return record;
  }

  private static HoodieSchema project(List<String> fieldNames) {
    Schema schema = SCHEMA.toAvroSchema();
    List<Schema.Field> fields = fieldNames.stream()
        .map(name -> new Schema.Field(name, schema.getField(name).schema(), null, schema.getField(name).defaultVal()))
        .collect(Collectors.toList());
    return HoodieSchema.fromAvroSchema(Schema.createRecord(schema.getName(), null, schema.getNamespace(), false, fields));
  }
}
