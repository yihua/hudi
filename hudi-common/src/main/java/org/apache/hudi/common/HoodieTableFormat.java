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

package org.apache.hudi.common;

import org.apache.hudi.avro.model.HoodieCleanMetadata;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.engine.HoodieEngineContext;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.TimelineFactory;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.metadata.TableMetadataFactory;
import org.apache.hudi.storage.StorageConfiguration;

import java.io.Serializable;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Supplier;

/**
 * External Table Format needs to implement this interface
 */
public interface HoodieTableFormat extends Serializable {

  /**
   * Returns the name of the table format.
   */
  String getName();

  /**
   * Initializes the table format implementation with the properties supplied from {@link org.apache.hudi.common.table.HoodieTableConfig}
   */
  default void init(Properties properties) {
  }

  /**
   * Called just after marking the write action as complete in hoodie timeline. Implementation expected to save additional state needed in
   * extraMetadata.
   *
   * @param commitMetadata HoodieCommitMetadata for commit or clustering action.
   * @param completedInstant completed instant in hoodie timeline
   * @param engineContext engine context used for execution - local,spark or flink etc.
   * @param metaClient metaClient from HoodieTable.
   * @param viewManager viewManager from HoodieTable.
   * @throws org.apache.hudi.exception.HoodieWriteConflictException when another writer of the table format committed
   *     a change the commit conflicts with. The instant then stays pending and is rolled back as a failed write.
   */

  default void commit(
      HoodieCommitMetadata commitMetadata,
      HoodieInstant completedInstant,
      HoodieEngineContext engineContext,
      HoodieTableMetaClient metaClient,
      FileSystemViewManager viewManager) {
  }

  /**
   * Called after marking the clean action as complete in hoodie timeline.
   *
   * @param cleanMetadata HoodieCleanMetadata for clean action.
   * @param completedInstant completed instant in hoodie timeline
   * @param engineContext engine context used for execution - local,spark or flink etc.
   * @param metaClient metaClient from HoodieTable.
   * @param viewManager viewManager from HoodieTable.
   */
  default void clean(
      HoodieCleanMetadata cleanMetadata,
      HoodieInstant completedInstant,
      HoodieEngineContext engineContext,
      HoodieTableMetaClient metaClient,
      FileSystemViewManager viewManager) {
  }

  /**
   * Called after archiving the instants in hoodie timeline.
   *
   * @param archivedInstants List of instants archived in hoodie timeline
   * @param engineContext engine context used for execution - local,spark or flink etc.
   * @param metaClient metaClient from HoodieTable.
   * @param viewManager  viewManager from HoodieTable.
   */
  default void archive(
      Supplier<List<HoodieInstant>> archivedInstants,
      HoodieEngineContext engineContext,
      HoodieTableMetaClient metaClient,
      FileSystemViewManager viewManager) {
  }

  /**
   * Called before rolling back the instant in hoodie timeline.
   *
   * @param instantToRollback instant to be rolled back in hoodie timeline.
   * @param engineContext engine context used for execution - local,spark or flink etc.
   * @param metaClient metaClient from HoodieTable.
   * @param viewManager viewManager from HoodieTable.
   */
  default void rollback(
      HoodieInstant instantToRollback,
      HoodieEngineContext engineContext,
      HoodieTableMetaClient metaClient,
      FileSystemViewManager viewManager) {
  }

  /**
   * Called after marking a rollback action as complete in hoodie timeline.
   *
   * @param rollbackInstant The completed rollback instant in hoodie timeline.
   * @param engineContext engine context used for execution - local,spark or flink etc.
   * @param metaClient  metaClient from HoodieTable.
   * @param viewManager viewManager from HoodieTable.
   */
  default void completedRollback(
      HoodieInstant rollbackInstant,
      HoodieEngineContext engineContext,
      HoodieTableMetaClient metaClient,
      FileSystemViewManager viewManager) {
  }

  /**
   * Called after marking a complete write action as "savepoint" in the hoodie timeline.
   *
   * @param savepointInstant The completed instant to be marked as savepoint.
   * @param engineContext engine context used for execution - local,spark or flink etc.
   * @param metaClient metaClient from HoodieTable.
   * @param viewManager viewManager from HoodieTable.
   */
  default void savepoint(
      HoodieInstant savepointInstant,
      HoodieEngineContext engineContext,
      HoodieTableMetaClient metaClient,
      FileSystemViewManager viewManager) {
  }

  /**
   * Called after marking a "restore" action as complete in the hoodie timeline.
   *
   * @param restoreCompletedInstant The completed restore instant in hoodie timeline.
   * @param engineContext           engine context used for execution - local,spark or flink etc.
   * @param metaClient              metaClient from HoodieTable.
   * @param viewManager             viewManager from HoodieTable.
   */

  default void restore(
      HoodieInstant restoreCompletedInstant,
      HoodieEngineContext engineContext,
      HoodieTableMetaClient metaClient,
      FileSystemViewManager viewManager) {
  }

  /**
   * Returns the per-row metadata columns this table format declares for base files, see {@link FormatMetaColumn},
   * or an empty list, the default. A rewrite of a base file stores them after the columns of the table, in this
   * order, and fails if it cannot carry them over.
   */
  default List<FormatMetaColumn> getFormatMetaColumns() {
    return Collections.emptyList();
  }

  /**
   * Returns the write configs the table format needs, which a write config takes for each key its writer does not set,
   * before it derives its other defaults from them. A table format whose tables other writers share uses it so that a
   * writer needs no concurrency setting of its own. None by default.
   *
   * @param writeProps properties the writer set, including the table's base path.
   */
  default Map<String, String> getWriteConfigDefaults(TypedProperties writeProps) {
    return Collections.emptyMap();
  }

  /**
   * Returns the changes that writers of the table format made to the table outside Hudi, computed against one state
   * of the table format's metadata, or empty for a table format without other writers, the default. A write client
   * calls it before it requests the instant of a write and keeps {@link ExternalChanges#getBaseState()} in the extra
   * metadata of the write's commit, so that {@link #commit} can check the commit against what other writers committed
   * since.
   *
   * @param engineContext engine context of the write client.
   * @param metaClient    metaClient of the table.
   * @param writeProps    properties of the write config.
   */
  default Option<ExternalChanges> getExternalChanges(
      HoodieEngineContext engineContext,
      HoodieTableMetaClient metaClient,
      TypedProperties writeProps) {
    return Option.empty();
  }

  /**
   * Changes that writers of a table format made to the table outside Hudi, see {@link #getExternalChanges}. When it has
   * splits, the write client adopts the changes before the write: it reads every split on the engine's executors and
   * upserts the records as one commit of its own, with {@link #getExtraMetadata()} and the base state in its extra
   * metadata, and the write starts on top of that commit.
   */
  interface ExternalChanges extends Serializable {

    /**
     * Returns the state of the table format's metadata the changes are computed against, as entries of commit extra
     * metadata.
     */
    Map<String, String> getBaseState();

    /**
     * Returns the units the changes are read in, in the order the changes were made, none when there is nothing to
     * adopt.
     */
    default List<ExternalChangeSplit> getSplits() {
      return Collections.emptyList();
    }

    /**
     * Reads one split, on an executor: the records the changes upsert, in the order they were written, and a record
     * without data, such as a {@code HoodieEmptyRecord}, for each key they delete. Of the records of all splits with one
     * key, a record with data wins over a delete, as when another writer updates a row by deleting it and adding its new
     * version, and of the records with data, the one read last, from the latest split, wins.
     */
    default Iterator<HoodieRecord> read(ExternalChangeSplit split, StorageConfiguration<?> storageConf) {
      throw new UnsupportedOperationException("Table format has no external changes to read");
    }

    /**
     * Returns the extra metadata of the commit that adopts the changes, which the table format's {@link #commit} reads
     * back.
     */
    default Map<String, String> getExtraMetadata() {
      return Collections.emptyMap();
    }
  }

  /**
   * A unit of the external changes of a table, see {@link ExternalChanges#getSplits()}.
   */
  interface ExternalChangeSplit extends Serializable {
  }

  /**
   * Return the timeline factory for table format.
   */
  TimelineFactory getTimelineFactory();

  /**
   * Return the table metadata factory for table format.
   */
  TableMetadataFactory getMetadataFactory();
}
