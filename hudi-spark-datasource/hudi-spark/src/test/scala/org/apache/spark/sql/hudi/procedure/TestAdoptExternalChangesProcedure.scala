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

package org.apache.spark.sql.hudi.procedure

import org.apache.hudi.common.model.{HoodieEmptyRecord, HoodieKey, HoodieRecord}
import org.apache.hudi.common.table.HoodieTableConfig
import org.apache.hudi.storage.StoragePath
import org.apache.hudi.tableformat.TestTableFormat
import org.apache.hudi.testutils.HoodieClientTestUtils.createMetaClient

import java.util.Collections

import scala.collection.JavaConverters._

class TestAdoptExternalChangesProcedure extends HoodieSparkProcedureTestBase {

  test("Test Call adopt_external_changes Procedure on a table without external changes") {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |create table $tableName (id int, name string, price double, ts long) using hudi
           | location '${tmp.getCanonicalPath}'
           | tblproperties (primaryKey = 'id', type = 'cow', orderingFields = 'ts')
           |""".stripMargin)
      spark.sql(s"insert into $tableName values(1, 'a1', 10, 1000)")
      val instants = createMetaClient(spark, tmp.getCanonicalPath).getActiveTimeline.countInstants()

      val result = spark.sql(s"call adopt_external_changes(table => '$tableName')").collect()

      assertResult(1)(result.length)
      assert(result(0).isNullAt(0))
      assertResult(instants)(createMetaClient(spark, tmp.getCanonicalPath).reloadActiveTimeline().countInstants())
    }
  }

  test("Test Call adopt_external_changes Procedure adopts the changes of another writer") {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |create table $tableName (id int, name string, price double, ts long) using hudi
           | location '${tmp.getCanonicalPath}'
           | tblproperties (primaryKey = 'id', type = 'cow', orderingFields = 'ts',
           |   '${HoodieTableConfig.TABLE_FORMAT.key}' = 'test-format')
           |""".stripMargin)
      spark.sql(s"insert into $tableName values(1, 'a1', 10, 1000), (2, 'a2', 20, 1000)")
      // The test format keys its state by the base path as the writer spells it, which the
      // procedure takes from the catalog, so the change is registered under each spelling.
      val location = spark.sessionState.catalog.getTableMetadata(
        spark.sessionState.sqlParser.parseTableIdentifier(tableName)).location
      val basePaths = Seq(tmp.getCanonicalPath, location.toString, new StoragePath(location).toString,
        createMetaClient(spark, tmp.getCanonicalPath).getBasePath.toString).distinct
      basePaths.foreach(basePath => TestTableFormat.setExternalChanges(basePath,
        Collections.singletonList[HoodieRecord[_]](
          new HoodieEmptyRecord(new HoodieKey("1", ""), HoodieRecord.HoodieRecordType.AVRO))))

      val result = spark.sql(s"call adopt_external_changes(table => '$tableName')").collect()

      assertResult(1)(result.length)
      val adoption = result(0).getString(0)
      assert(adoption != null, "the pending change of the other writer must be adopted")
      assertResult(Seq(adoption))(basePaths.flatMap(path => TestTableFormat.getAdoptionInstants(path).asScala))
      checkAnswer(s"select id, name from $tableName")(Seq(2, "a2"))
      TestTableFormat.tearDown()
    }
  }
}
