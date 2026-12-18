#!/usr/bin/env bash
#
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

# Prints what select_jobs.py prints for the change under test: the test jobs it cannot affect, then
# the reason. Usage: skipped-jobs.sh queue|fork
#   queue: the change from BASE_SHA to HEAD_SHA of a merge-queue entry.
#   fork:  the change from the merge base with apache/hudi master to GITHUB_SHA of a fork push.
# Fails on any error. Only commits are fetched to find the merge base, and only the trees of the
# two commits to diff, never file contents.
set -euo pipefail
set -x  # EXPERIMENT ONLY

mode=$1
repository="$GITHUB_SERVER_URL/$GITHUB_REPOSITORY.git"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

if [ "$mode" = queue ]; then
  base=$BASE_SHA
  head=$HEAD_SHA
elif [ "$mode" = fork ]; then
  head=$GITHUB_SHA
  git init -q "$work/history"
  base=
  for depth in 200 2147483647; do
    git -C "$work/history" fetch -q --no-tags --filter=tree:0 --depth="$depth" \
      "$GITHUB_SERVER_URL/apache/hudi.git" +refs/heads/master:refs/upstream/master
    git -C "$work/history" fetch -q --no-tags --filter=tree:0 --depth="$depth" "$repository" "$head"
    if base=$(git -C "$work/history" merge-base refs/upstream/master "$head"); then
      break
    fi
  done
  if [ -z "$base" ]; then
    echo "no merge base of $head with apache/hudi master" >&2
    exit 1
  fi
  # EXPERIMENT ONLY: report the merge base, then compare with the parent commit so that only the
  # last commit (a hudi-flink change) counts.
  echo "experiment: merge base with apache/hudi master is $base" >> "$GITHUB_STEP_SUMMARY"
  echo "experiment: merge base with apache/hudi master is $base" >&2
  base=$(git -C "$work/history" rev-parse "$head^")
else
  echo "unknown mode: $mode" >&2
  exit 1
fi

git init -q "$work/trees"
git -C "$work/trees" fetch -q --no-tags --depth=1 --filter=blob:none "$repository" "$base" "$head"
git -C "$work/trees" diff --no-renames --name-only "$base" "$head" \
  | python3 "$GITHUB_ACTION_PATH/../../ci/scripts/select_jobs.py" "$GITHUB_WORKSPACE"
