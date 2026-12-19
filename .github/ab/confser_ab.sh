#!/usr/bin/env bash
# A/B/A/B of the HadoopStorageConfiguration key/value serialization (.github/ab/confser.patch) on one
# runner. Every round reinstalls hudi-hadoop-common, checks which class the installed jar holds, then
# runs the same Scala DML suites and the same TestHoodieBackedMetadata methods.
set -uo pipefail

F=hudi-hadoop-common/src/main/java/org/apache/hudi/storage/hadoop/HadoopStorageConfiguration.java
PATCH=.github/ab/confser.patch
JAR=$HOME/.m2/repository/org/apache/hudi/hudi-hadoop-common/1.3.0-SNAPSHOT/hudi-hadoop-common-1.3.0-SNAPSHOT.jar
CLS=org/apache/hudi/storage/hadoop/HadoopStorageConfiguration.class
SUITES=org.apache.spark.sql.hudi.dml.others.TestDeleteTable,org.apache.spark.sql.hudi.dml.others.TestDeleteFromTable,org.apache.spark.sql.hudi.dml.others.TestHoodieTableValuedFunction,org.apache.spark.sql.hudi.dml.mergeinto.TestPartialUpdateForMergeInto,org.apache.spark.sql.hudi.dml.mergeinto.TestMergeIntoTableWithNonRecordKeyField
JTEST='TestHoodieBackedMetadata#testTableOperations*+testMetadataInsertUpsertClean*+testInsertUpsertCluster+testRollbackOperations*+testSync'
PROFILES="-Pjava17 -D$SCALA_PROFILE -D$SPARK_PROFILE"
MOD=hudi-spark-datasource/hudi-spark
SUMMARY=ab/summary.txt
mkdir -p ab
: > $SUMMARY

i=0
for mode in off on off on; do
  i=$((i+1))
  d=ab/$i-$mode
  mkdir -p $d
  git checkout -- "$F"
  if [ $mode = on ]; then git apply "$PATCH" || exit 1; fi

  t0=$(date +%s)
  mvn install -pl hudi-hadoop-common -DskipTests $PROFILES $MVN_ARGS $MVN_SKIP_CHECKS > $d/install.log 2>&1 || { tail -50 $d/install.log; exit 1; }
  t_install=$(( $(date +%s) - t0 ))
  sha=$(unzip -p "$JAR" $CLS | sha256sum | cut -c1-16)
  text_refs=$(unzip -p "$JAR" $CLS | grep -a -c 'org/apache/hadoop/io/Text' || true)
  if { [ $mode = on ] && [ "$text_refs" = 0 ]; } || { [ $mode = off ] && [ "$text_refs" != 0 ]; }; then
    echo "round $i: installed jar does not hold the $mode class (Text refs $text_refs)"; exit 1
  fi

  rm -rf $MOD/target/surefire-reports
  t0=$(date +%s)
  mvn test -Punit-tests $PROFILES -Dtest=skipJavaTests -Dsurefire.failIfNoSpecifiedTests=false -Dsuites=$SUITES -pl $MOD $MVN_ARGS $MVN_SKIP_CHECKS -Djacoco.skip=$JACOCO_SKIP -Dhudi.spark.test.sharedSession=true -Dhudi.scalatest.parallel=true -Dhudi.scalatest.threads=2 > $d/scala.log 2>&1
  rc_scala=$?
  t_scala=$(( $(date +%s) - t0 ))
  cp -r $MOD/target/surefire-reports $d/scala-reports 2>/dev/null

  rm -rf $MOD/target/surefire-reports
  t0=$(date +%s)
  mvn test -Pfunctional-tests $PROFILES "-Dtest=$JTEST" -Dsurefire.failIfNoSpecifiedTests=false -pl $MOD $MVN_ARGS $MVN_SKIP_CHECKS -Djacoco.skip=$JACOCO_SKIP > $d/java.log 2>&1
  rc_java=$?
  t_java=$(( $(date +%s) - t0 ))
  cp -r $MOD/target/surefire-reports $d/java-reports 2>/dev/null

  scala_run=$(grep -a 'Run completed in' $d/scala.log | tail -1 | sed 's/.*Run completed in //')
  scala_tests=$(grep -a 'Tests: succeeded' $d/scala.log | tail -1 | sed 's/.*Tests: //')
  java_res=$(grep -a 'Tests run:.*in org.apache.hudi.functional.TestHoodieBackedMetadata' $d/java.log | tail -1 | sed 's/.*Tests run/Tests run/')
  cp_jar=$(grep -a -o '[^:"]*hudi-hadoop-common-1.3.0-SNAPSHOT.jar' $d/java-reports/TEST-*TestHoodieBackedMetadata*.xml 2>/dev/null | sort -u | tr '\n' ' ')
  line="ROUND $i mode=$mode class=$sha textRefs=$text_refs install_s=$t_install scala_mvn_s=$t_scala rc=$rc_scala scala_run='$scala_run' scala_tests='$scala_tests' java_mvn_s=$t_java rc=$rc_java java='$java_res' testcp_jar='$cp_jar'"
  echo "$line" | tee -a $SUMMARY
  grep -a -E 'Compiling [0-9]+ source|Nothing to compile|Changes detected' $d/scala.log $d/java.log | sed 's/^/  /' | head -20
  if [ $rc_scala != 0 ] || [ $rc_java != 0 ]; then
    tail -80 $d/scala.log; tail -80 $d/java.log; exit 1
  fi
done
git checkout -- "$F"
cat $SUMMARY
