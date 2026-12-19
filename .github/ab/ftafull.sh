#!/usr/bin/env bash
# Full fta test step, as in bot.yml, for VARIANT=base (stock) or VARIANT=cuts (NoForkLocalFileSystem for the test
# Spark conf and new Configuration(), plus .github/ab/hfilebuf.patch in a reinstalled hudi-common).
set -uo pipefail
OUT=$RUNNER_TEMP/ab
mkdir -p "$OUT/nofork"
[ -x /usr/bin/time ] || { timeout 180 sudo apt-get update -qq > /dev/null 2>&1; timeout 180 sudo apt-get install -y -qq time > /dev/null 2>&1; }
PROFILES="-Pjava17 -D$SCALA_PROFILE -D$SPARK_PROFILE"
TC=hudi-spark-datasource/hudi-spark/target/test-classes
if [ "$VARIANT" = cuts ]; then
  git apply .github/ab/hfilebuf.patch || exit 1
  mvn install -pl hudi-common -DskipTests $PROFILES $MVN_ARGS $MVN_SKIP_CHECKS > "$OUT/install.log" 2>&1 || { tail -60 "$OUT/install.log"; exit 1; }
  cp .github/ab/core-site-nofork.xml $TC/core-site.xml
  export HUDI_TEST_FS_FILE_IMPL=org.apache.hudi.testutils.NoForkLocalFileSystem
fi
export HUDI_NOFORK_REPORT_DIR=$OUT/nofork
p0=$(awk '/^processes/ {print $2}' /proc/stat); t0=$(date +%s)
/usr/bin/time -v -o "$OUT/time.txt" mvn test -Pfunctional-tests $PROFILES -pl "$SPARK_COMMON_MODULES,$SPARK_MODULES" \
  $MVN_ARGS $MVN_SKIP_CHECKS -Djacoco.skip=$JACOCO_SKIP
rc=$?
wall=$(( $(date +%s) - t0 )); p1=$(awk '/^processes/ {print $2}' /proc/stat)
user=$(awk -F': ' '/User time/ {print $2}' "$OUT/time.txt"); sys=$(awk -F': ' '/System time/ {print $2}' "$OUT/time.txt")
echo "VARIANT=$VARIANT rc=$rc wall_s=$wall user_s=$user sys_s=$sys forks=$((p1-p0)) nofork: $(cat $OUT/nofork/*.txt 2>/dev/null | tr '\n' ' ')" | tee "$OUT/summary.txt"
exit $rc
