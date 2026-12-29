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

package org.apache.hudi.config;

import org.apache.hudi.client.transaction.lock.InProcessLockProvider;
import org.apache.hudi.common.config.TypedProperties;
import org.apache.hudi.common.model.HoodieFailedWritesCleaningPolicy;
import org.apache.hudi.common.model.WriteConcurrencyMode;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.tableformat.TestTableFormat;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * A table format's write config defaults reach the write config, and Hudi's defaults derived from them follow.
 */
class TestHoodieWriteConfigTableFormatDefaults {

  private static HoodieWriteConfig build(boolean formatAsksForDefaults, TypedProperties userProps) {
    TypedProperties props = new TypedProperties();
    props.setProperty(HoodieTableConfig.TABLE_FORMAT.key(), "test-format");
    props.setProperty(TestTableFormat.WRITE_CONFIG_DEFAULTS_ENABLED, String.valueOf(formatAsksForDefaults));
    props.putAll(userProps);
    return HoodieWriteConfig.newBuilder().withPath("/tmp/format_defaults").withProperties(props).build();
  }

  @Test
  void formatDefaultsApplyWithLazyCleaningOfFailedWrites() {
    HoodieWriteConfig config = build(true, new TypedProperties());
    assertEquals(WriteConcurrencyMode.OPTIMISTIC_CONCURRENCY_CONTROL, config.getWriteConcurrencyMode());
    assertEquals(InProcessLockProvider.class.getName(), config.getLockProviderClass());
    assertEquals(HoodieFailedWritesCleaningPolicy.LAZY, config.getFailedWritesCleanPolicy());
  }

  @Test
  void writerSettingWinsOverTheFormatDefault() {
    TypedProperties userProps = new TypedProperties();
    userProps.setProperty(HoodieWriteConfig.WRITE_CONCURRENCY_MODE.key(), WriteConcurrencyMode.SINGLE_WRITER.name());
    HoodieWriteConfig config = build(true, userProps);
    assertEquals(WriteConcurrencyMode.SINGLE_WRITER, config.getWriteConcurrencyMode());
    assertEquals(HoodieFailedWritesCleaningPolicy.EAGER, config.getFailedWritesCleanPolicy());
  }

  @Test
  void formatWithoutDefaultsLeavesHudiDefaults() {
    HoodieWriteConfig config = build(false, new TypedProperties());
    assertEquals(WriteConcurrencyMode.SINGLE_WRITER, config.getWriteConcurrencyMode());
    assertFalse(config.isLockRequired());
  }
}
