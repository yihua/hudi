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

package org.apache.hudi.storage.hadoop;

import org.apache.hudi.hadoop.fs.inline.InLineFileSystem;
import org.apache.hudi.io.storage.BaseTestStorageConfiguration;
import org.apache.hudi.storage.StorageConfiguration;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Tests {@link HadoopStorageConfiguration}.
 */
public class TestHadoopStorageConfiguration extends BaseTestStorageConfiguration<Configuration> {
  @Override
  protected StorageConfiguration<Configuration> getStorageConfiguration(Configuration conf) {
    return new HadoopStorageConfiguration(conf);
  }

  @Override
  protected Configuration getConf(Map<String, String> mapping) {
    Configuration conf = new Configuration();
    mapping.forEach(conf::set);
    return conf;
  }

  /**
   * Verifies getInline() derives from this object's underlying config (caller-supplied
   * configs like S3 credentials carry over) as an independent copy, with the inline FS
   * implementation registered.
   */
  @Test
  public void testGetInlineCarriesOverExistingConfigs() {
    Configuration conf = new Configuration();
    conf.set("fs.s3a.access.key", "test-access-key");
    StorageConfiguration<Configuration> storageConf = new HadoopStorageConfiguration(conf);

    StorageConfiguration<Configuration> inlineConf = storageConf.getInline();
    assertEquals("test-access-key", inlineConf.getString("fs.s3a.access.key").get());
    assertEquals(InLineFileSystem.class.getName(),
        inlineConf.getString("fs." + InLineFileSystem.SCHEME + ".impl").get());

    // the inline conf is a copy; mutating it must not leak back into the source conf
    inlineConf.set("fs.s3a.access.key", "mutated");
    assertEquals("test-access-key", storageConf.getString("fs.s3a.access.key").get());
  }

  /**
   * A Java serialization round trip keeps every property with its raw value: unexpanded variables, the keys a
   * deprecated key sets, and empty values.
   */
  @Test
  public void testSerializationKeepsRawProperties() throws Exception {
    Configuration conf = new Configuration();
    conf.set("hoodie.test.base", "/tmp/base");
    conf.set("hoodie.test.path", "${hoodie.test.base}/table");
    conf.set("hoodie.test.empty", "");
    // deprecated name of fs.defaultFS
    conf.set("fs.default.name", "file:///tmp");

    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(new HadoopStorageConfiguration(conf));
    }
    Configuration deserialized;
    try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      deserialized = ((HadoopStorageConfiguration) in.readObject()).unwrap();
    }

    assertEquals(rawProperties(conf), rawProperties(deserialized));
    assertEquals("${hoodie.test.base}/table", deserialized.getRaw("hoodie.test.path"));
    assertEquals("/tmp/base/table", deserialized.get("hoodie.test.path"));
    assertEquals("", deserialized.get("hoodie.test.empty"));
    assertEquals("file:///tmp", deserialized.get("fs.defaultFS"));
  }

  private static Map<String, String> rawProperties(Configuration conf) {
    Map<String, String> properties = new TreeMap<>();
    conf.iterator().forEachRemaining(entry -> properties.put(entry.getKey(), entry.getValue()));
    return properties;
  }
}
