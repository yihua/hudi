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

package org.apache.hudi.testutils;

import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Lets the test cases of one class that perform the same write on the same table state write it once.
 *
 * <p>The first case runs the write and saves a copy of the resulting table directory. A later case whose table is
 * in the same state before the write (same file names and sizes, same {@code hoodie.properties} entries) and whose
 * write parameters are equal restores that copy into its own base path instead of writing. A case that diverged
 * (another write, a read that changed the table) does not match and writes for itself. Every case works on its own
 * copy, so it may write, roll back or delete after a restore without affecting other cases.
 *
 * <p>The write parameters must name everything the write depends on besides the table state: options, operation,
 * save mode and input data. A test whose input is random or depends on state outside the table must not use it.
 *
 * <p>Register {@link Extension} on the test class; the saved states are deleted after the class finishes. Run with
 * {@code -Dhudi.test.reuseTableStates=false} to write every state, for comparison.
 */
public final class TableStateCache {

  private static final Map<Class<?>, TableStateCache> CACHES = new ConcurrentHashMap<>();
  private static final boolean ENABLED = Boolean.parseBoolean(System.getProperty("hudi.test.reuseTableStates", "true"));

  private final Path root;
  private final Map<String, Path> states = new HashMap<>();
  private final List<String> trace = new ArrayList<>();
  private String currentTest = "";
  private int written;
  private int restored;

  private TableStateCache(Path root) {
    this.root = root;
  }

  public static TableStateCache of(Class<?> testClass) {
    TableStateCache cache = CACHES.get(testClass);
    if (cache == null) {
      throw new IllegalStateException(testClass.getName() + " does not register " + Extension.class.getName());
    }
    return cache;
  }

  /**
   * Runs {@code write} on the table at {@code basePath}, or restores the state the same write produced from the same
   * starting state in an earlier case.
   *
   * @return true if the state was restored instead of written
   */
  public synchronized boolean writeOrRestore(String basePath, String writeParams, Runnable write) {
    if (!ENABLED) {
      write.run();
      written++;
      return false;
    }
    Path table = Paths.get(basePath);
    String key = fingerprint(table) + "\n" + writeParams;
    Path state = states.get(key);
    if (state != null) {
      deleteContents(table);
      copyTree(state, table);
      restored++;
      trace.add(currentTest + " restored " + state.getFileName());
      return true;
    }
    write.run();
    Path saved = root.resolve(String.valueOf(states.size()));
    copyTree(table, saved);
    states.put(key, saved);
    written++;
    trace.add(currentTest + " wrote " + saved.getFileName());
    return false;
  }

  public synchronized int getWritten() {
    return written;
  }

  public synchronized int getRestored() {
    return restored;
  }

  private static String fingerprint(Path table) {
    if (!Files.exists(table)) {
      return "absent";
    }
    try (Stream<Path> files = Files.walk(table)) {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      for (Path file : files.filter(Files::isRegularFile).sorted().collect(Collectors.toList())) {
        String entry = table.relativize(file) + ":";
        // hoodie.properties carries a save timestamp in a comment line; compare its entries only
        if (file.getFileName().toString().equals("hoodie.properties")) {
          Properties props = new Properties();
          try (InputStream in = Files.newInputStream(file)) {
            props.load(in);
          }
          entry += new TreeMap<>(props);
        } else {
          entry += Files.size(file);
        }
        digest.update((entry + "\n").getBytes(StandardCharsets.UTF_8));
      }
      StringBuilder hex = new StringBuilder();
      for (byte b : digest.digest()) {
        hex.append(String.format("%02x", b));
      }
      return hex.toString();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  private static void copyTree(Path source, Path target) {
    try (Stream<Path> paths = Files.walk(source)) {
      for (Path path : paths.sorted().collect(Collectors.toList())) {
        Path dest = target.resolve(source.relativize(path).toString());
        if (Files.isDirectory(path)) {
          Files.createDirectories(dest);
        } else {
          Files.copy(path, dest, StandardCopyOption.COPY_ATTRIBUTES, StandardCopyOption.REPLACE_EXISTING);
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static void deleteContents(Path dir) {
    if (!Files.exists(dir)) {
      return;
    }
    try (Stream<Path> paths = Files.walk(dir)) {
      List<Path> toDelete = new ArrayList<>(paths.sorted(Comparator.reverseOrder()).collect(Collectors.toList()));
      toDelete.remove(dir);
      for (Path path : toDelete) {
        Files.delete(path);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * Creates the cache of a test class before its first test and deletes the saved states after its last.
   */
  public static final class Extension implements BeforeAllCallback, BeforeEachCallback, AfterAllCallback {
    @Override
    public void beforeAll(ExtensionContext context) throws IOException {
      Class<?> testClass = context.getRequiredTestClass();
      CACHES.put(testClass, new TableStateCache(Files.createTempDirectory("table-states-" + testClass.getSimpleName())));
    }

    @Override
    public void beforeEach(ExtensionContext context) {
      TableStateCache cache = CACHES.get(context.getRequiredTestClass());
      synchronized (cache) {
        cache.currentTest = context.getRequiredTestMethod().getName() + context.getDisplayName();
      }
    }

    @Override
    public void afterAll(ExtensionContext context) {
      Class<?> testClass = context.getRequiredTestClass();
      TableStateCache cache = CACHES.remove(testClass);
      if (cache != null) {
        System.out.println("TableStateCache " + testClass.getSimpleName() + ": written=" + cache.written
            + " restored=" + cache.restored + "\n  " + String.join("\n  ", cache.trace));
        deleteContents(cache.root);
        try {
          Files.deleteIfExists(cache.root);
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        }
      }
    }
  }
}
