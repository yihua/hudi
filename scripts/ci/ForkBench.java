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

import java.io.File;
import java.nio.file.Files;
import java.nio.file.attribute.PosixFilePermissions;

/** Cost of one chmod / ls -ld through a child process (what Hadoop's RawLocalFileSystem does without the native library) vs java.nio. */
public class ForkBench {
  static double run(int n, String... cmd) throws Exception {
    long a = System.nanoTime();
    for (int i = 0; i < n; i++) {
      Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
      p.getInputStream().readAllBytes();
      p.waitFor();
    }
    return (System.nanoTime() - a) / 1e6 / n;
  }

  public static void main(String[] args) throws Exception {
    File f = File.createTempFile("forkbench", ".txt");
    run(50, "chmod", "0644", f.getPath());
    double chmod = run(300, "chmod", "0644", f.getPath());
    double ls = run(300, "ls", "-ld", f.getPath());
    long a = System.nanoTime();
    for (int i = 0; i < 20000; i++) {
      Files.setPosixFilePermissions(f.toPath(), PosixFilePermissions.fromString("rw-r--r--"));
    }
    double nio = (System.nanoTime() - a) / 1e6 / 20000;
    System.out.printf("FORKBENCH os=%s java=%s cpus=%d chmod_fork_ms=%.3f ls_fork_ms=%.3f chmod_nio_ms=%.5f launch=%s%n",
        System.getProperty("os.name"), System.getProperty("java.version"), Runtime.getRuntime().availableProcessors(), chmod, ls, nio,
        System.getProperty("jdk.lang.Process.launchMechanism"));
    f.delete();
  }
}
