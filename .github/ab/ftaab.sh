#!/usr/bin/env bash
# Same-runner A/B of fta CPU cuts on a fixed subset of fta classes. Modes:
#   off    stock
#   nofork core-site.xml in hudi-spark test-classes sets fs.file.impl to NoForkLocalFileSystem
#   c1     nofork + -XX:TieredStopAtLevel=1 for every JVM (JDK_JAVA_OPTIONS)
# Every round records wall, user+sys CPU of the mvn process tree (/usr/bin/time), child processes by command
# (process accounting), NoForkLocalFileSystem call counts per JVM, and the surefire reports.
set -uo pipefail
MODES=${AB_MODES:-"off nofork c1 off nofork c1"}
TESTS=${AB_TESTS:-"TestHoodieClientOnCopyOnWriteStorage,TestHoodieSparkMergeOnReadTableRollback,TestRecordLevelIndex"}
MOD=hudi-spark-datasource/hudi-spark
TC=$MOD/target/test-classes
OUT=$RUNNER_TEMP/ab
PROFILES="-Pjava17 -D$SCALA_PROFILE -D$SPARK_PROFILE"
mkdir -p "$OUT"
: > "$OUT/summary.txt"
{ nproc; lscpu | head -20; free -m; } > "$OUT/machine.txt"
timeout 180 sudo apt-get update -qq > /dev/null 2>&1
timeout 180 sudo apt-get install -y -qq acct time > "$OUT/apt.log" 2>&1

# Compile the test classes once, outside the timed rounds.
mvn test-compile $PROFILES -pl $MOD $MVN_ARGS $MVN_SKIP_CHECKS -Djacoco.skip=$JACOCO_SKIP > "$OUT/test-compile.log" 2>&1 || { tail -80 "$OUT/test-compile.log"; exit 1; }
ls -la $TC/org/apache/hudi/testutils/NoForkLocalFileSystem*.class || exit 1

i=0
for mode in $MODES; do
  i=$((i+1))
  d=$OUT/$i-$mode
  mkdir -p "$d/nofork"
  rm -f $TC/core-site.xml
  JOPTS=""
  if [ $mode != off ]; then cp .github/ab/core-site-nofork.xml $TC/core-site.xml; fi
  if [ $mode = c1 ]; then JOPTS="-XX:TieredStopAtLevel=1"; fi
  rm -rf $MOD/target/surefire-reports
  sudo rm -f /var/log/account/pacct-ab && sudo touch /var/log/account/pacct-ab && sudo accton /var/log/account/pacct-ab
  p0=$(awk '/^processes/ {print $2}' /proc/stat)
  t0=$(date +%s)
  HUDI_NOFORK_REPORT_DIR=$d/nofork JDK_JAVA_OPTIONS="$JOPTS" /usr/bin/time -v -o "$d/time.txt" \
    mvn test -Pfunctional-tests $PROFILES -pl $MOD "-Dtest=$TESTS" -Dsurefire.failIfNoSpecifiedTests=false \
    $MVN_ARGS $MVN_SKIP_CHECKS -Djacoco.skip=$JACOCO_SKIP > "$d/mvn.log" 2>&1
  rc=$?
  wall=$(( $(date +%s) - t0 ))
  p1=$(awk '/^processes/ {print $2}' /proc/stat)
  sudo accton off
  sudo lastcomm -f /var/log/account/pacct-ab 2>/dev/null | awk '{print $1}' | sort | uniq -c | sort -rn | head -15 > "$d/children.txt"
  cp -r $MOD/target/surefire-reports "$d/" 2>/dev/null
  user=$(awk -F': ' '/User time/ {print $2}' "$d/time.txt")
  sys=$(awk -F': ' '/System time/ {print $2}' "$d/time.txt")
  chmods=$(awk '$2=="chmod" {print $1}' "$d/children.txt"); lss=$(awk '$2=="ls" {print $1}' "$d/children.txt")
  res=$(grep -a -E 'Tests run: [0-9]+, Failures' "$d/mvn.log" | tail -1 | sed 's/.*Tests run/Tests run/')
  classes=$(python3 - "$d/surefire-reports" <<'PY'
import sys, glob, xml.etree.ElementTree as ET
out = []
for f in sorted(glob.glob(sys.argv[1] + '/TEST-*.xml')):
    r = ET.parse(f).getroot()
    out.append('%s=%.0f/%s' % (r.get('name').split('.')[-1], float(r.get('time', 0)), r.get('tests')))
print(' '.join(out))
PY
)
  nofork=$(cat "$d"/nofork/*.txt 2>/dev/null | tr '\n' ' ')
  line="ROUND $i mode=$mode rc=$rc wall_s=$wall user_s=$user sys_s=$sys forks=$((p1-p0)) chmod=${chmods:-0} ls=${lss:-0} [$res] classes: $classes nofork: $nofork"
  echo "$line" | tee -a "$OUT/summary.txt"
  if [ $rc != 0 ]; then tail -60 "$d/mvn.log"; fi
done
rm -f $TC/core-site.xml
sudo chmod -R a+r "$OUT"
cat "$OUT/summary.txt"
