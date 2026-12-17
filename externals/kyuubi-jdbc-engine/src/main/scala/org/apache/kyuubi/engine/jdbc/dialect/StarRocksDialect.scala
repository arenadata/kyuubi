/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kyuubi.engine.jdbc.dialect

import java.sql.{Connection, ResultSet, Statement}
import java.util.Locale

import org.apache.kyuubi.engine.jdbc.schema.{JdbcTRowSetGenerator, SchemaHelper}
import org.apache.kyuubi.engine.jdbc.starrocks.{StarRocksSchemaHelper, StarRocksTRowSetGenerator}

class StarRocksDialect extends MySQLDialect {

  /**
   * StarRocks is reached through either driver, and the MariaDB Connector/J semantics
   * differ by major version: 2.x keeps MySQL's `Integer.MIN_VALUE` streaming idiom, while
   * 3.x rejects negative fetch sizes and streams when a positive fetch size is set on a
   * forward-only, read-only statement. Applying the requested size, at least 1, works on
   * both majors; MySQL Connector/J keeps its row-by-row streaming idiom.
   */
  override def createStatement(connection: Connection, fetchSize: Int): Statement = {
    val statement =
      connection.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)
    val driverName = connection.getMetaData.getDriverName
    if (driverName != null && driverName.toLowerCase(Locale.ROOT).contains("mariadb")) {
      statement.setFetchSize(math.max(fetchSize, 1))
    } else {
      statement.setFetchSize(Integer.MIN_VALUE)
    }
    statement
  }
  override def name(): String = "starrocks"

  override def getTRowSetGenerator(): JdbcTRowSetGenerator = new StarRocksTRowSetGenerator

  override def getSchemaHelper(): SchemaHelper = new StarRocksSchemaHelper

}
