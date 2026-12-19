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

package org.apache.hudi.testutils.fs;

import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The local file system for tests, registered as {@code fs.file.impl} by the {@code core-site.xml} of this module.
 *
 * <p>Without the Hadoop native library, {@link RawLocalFileSystem} starts a process for every file and directory it
 * creates ({@code chmod}) and for every status whose permission, owner or group is read ({@code ls -ld}), which a
 * recursive listing does for each file. This file system sets and reads the same attributes through
 * {@code java.nio.file}, so the files on disk and the statuses returned are the same, without the processes.
 */
public class NoForkLocalFileSystem extends LocalFileSystem {

  /** Calls served without a process, for a test to assert that this file system is in use. */
  public static final AtomicLong SET_PERMISSION_CALLS = new AtomicLong();
  public static final AtomicLong GET_FILE_STATUS_CALLS = new AtomicLong();

  // ci-exp only: leaves the call counts of this JVM in the temp directory for the workflow to print
  static {
    Runtime.getRuntime().addShutdownHook(new Thread(() -> {
      try {
        Files.write(new File(System.getProperty("java.io.tmpdir"), "nofork-fs-" + System.nanoTime() + ".txt").toPath(),
            ("NOFORK_FS setPermission=" + SET_PERMISSION_CALLS.get() + " getFileStatus=" + GET_FILE_STATUS_CALLS.get() + "\n").getBytes(StandardCharsets.UTF_8));
      } catch (IOException e) {
        throw new IllegalStateException(e);
      }
    }));
  }

  public NoForkLocalFileSystem() {
    super(new NoForkRawLocalFileSystem());
  }

  static class NoForkRawLocalFileSystem extends RawLocalFileSystem {

    @Override
    public void setPermission(Path p, FsPermission permission) throws IOException {
      SET_PERMISSION_CALLS.incrementAndGet();
      Files.setPosixFilePermissions(pathToFile(p).toPath(), toPosix(permission));
    }

    @Override
    public FileStatus getFileStatus(Path f) throws IOException {
      File file = pathToFile(f);
      PosixFileAttributes attrs;
      try {
        attrs = Files.readAttributes(file.toPath(), PosixFileAttributes.class);
      } catch (NoSuchFileException e) {
        throw new FileNotFoundException("File " + f + " does not exist");
      }
      GET_FILE_STATUS_CALLS.incrementAndGet();
      return new FileStatus(attrs.size(), attrs.isDirectory(), 1, getDefaultBlockSize(f),
          attrs.lastModifiedTime().toMillis(), attrs.lastAccessTime().toMillis(),
          fromPosix(attrs.permissions()), attrs.owner().getName(), attrs.group().getName(),
          new Path(file.getPath()).makeQualified(getUri(), getWorkingDirectory()));
    }

    @Override
    public FileStatus[] listStatus(Path f) throws IOException {
      File file = pathToFile(f);
      if (file.exists() && !file.isDirectory()) {
        return new FileStatus[] {getFileStatus(f)};
      }
      // lists the names and calls getFileStatus above for each
      return super.listStatus(f);
    }

    private static Set<PosixFilePermission> toPosix(FsPermission permission) {
      return PosixFilePermissions.fromString(
          permission.getUserAction().SYMBOL + permission.getGroupAction().SYMBOL + permission.getOtherAction().SYMBOL);
    }

    private static FsPermission fromPosix(Set<PosixFilePermission> permissions) {
      return FsPermission.valueOf("-" + PosixFilePermissions.toString(permissions));
    }
  }
}
