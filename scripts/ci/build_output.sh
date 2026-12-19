#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
# Hands the output of a build job of .github/workflows/bot.yml to the test jobs that need it.
#
#   build_output.sh pack <dir>    in the build job, after `mvn install`
#   build_output.sh unpack <dir>  in a test job, before its `mvn test` steps
#
# The archives hold every target directory of the checkout and the Hudi snapshots of the local
# repository. They leave out target/lib, where the package phase copies a module's dependencies for
# the scripts and integration tests that launch it (3.9 GB of the Spark 4 build); no unit or
# functional test reads it. They keep the module jars: a test step that found its upstream tests
# jar missing would build it anew, and the module that needs it would then recompile its tests.
# Both keep the modification times of the build to the nanosecond (POSIX format; the default GNU
# format rounds them to the second), so the generated sources stay older than the classes compiled
# from them. scala-maven-plugin recompiles a module whose source is as new as its last compilation,
# and ANTLR writes the parsers of hudi-spark and hudi-spark4.x in the second before it compiles.
#
# A test job checks the sources out after the build job compiled them, so they are newer than the
# classes. maven-compiler-plugin recompiles a module with a source newer than its class, and
# scala-maven-plugin one with a source newer than its last compilation, so unpack dates every
# checked-out file back to 2000. Nothing else in the job reads those times.
set -euo pipefail

mode=$1
dir=$2
workspace=${GITHUB_WORKSPACE:-$PWD}
repository=$HOME/.m2/repository

case "$mode" in
  pack)
    mkdir -p "$dir"
    start=$SECONDS
    (cd "$workspace" && find . -path ./.git -prune -o -type d -name target -prune -print | sort \
      | while read -r target; do find "$target" -mindepth 1 -maxdepth 1 ! -name lib; done) > "$dir/workspace.list"
    (cd "$repository" && find org/apache/hudi -mindepth 2 -maxdepth 2 -type d -name '*-SNAPSHOT' | sort) > "$dir/repository.list"
    tar --format=posix -C "$workspace" -I 'zstd -T0 -3' -cf "$dir/workspace.tar.zst" -T "$dir/workspace.list"
    tar --format=posix -C "$repository" -I 'zstd -T0 -3' -cf "$dir/repository.tar.zst" -T "$dir/repository.list"
    echo "Packed $(wc -l < "$dir/workspace.list") target entries and $(wc -l < "$dir/repository.list") snapshots in $((SECONDS - start)) s:"
    ls -l "$dir"
    ;;
  unpack)
    start=$SECONDS
    mkdir -p "$repository"
    tar -C "$workspace" -I 'zstd -d -T0' -xf "$dir/workspace.tar.zst"
    tar -C "$repository" -I 'zstd -d -T0' -xf "$dir/repository.tar.zst"
    git -C "$workspace" ls-files -z | (cd "$workspace" && xargs -0 touch -c -h -m -d '2000-01-01 00:00:00 UTC')
    echo "Unpacked $(du -sh "$dir" | cut -f1) in $((SECONDS - start)) s."
    ;;
  *)
    echo "usage: $0 pack|unpack <dir>" >&2
    exit 1
    ;;
esac
