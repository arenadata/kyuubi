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

import java.sql.{Connection, DatabaseMetaData, ResultSet, Statement}

import org.mockito.Mockito.{mock, verify, when}

import org.apache.kyuubi.KyuubiFunSuite

class StarRocksDialectSuite extends KyuubiFunSuite {

  private def connectionReportingDriver(driverName: String): (Connection, Statement) = {
    val connection = mock(classOf[Connection])
    val metaData = mock(classOf[DatabaseMetaData])
    val statement = mock(classOf[Statement])
    when(connection.getMetaData).thenReturn(metaData)
    when(metaData.getDriverName).thenReturn(driverName)
    when(connection.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY))
      .thenReturn(statement)
    connection -> statement
  }

  test("the MySQL driver keeps the row-by-row streaming fetch idiom") {
    val (connection, statement) = connectionReportingDriver("MySQL Connector/J")
    new StarRocksDialect().createStatement(connection, 1000)
    verify(statement).setFetchSize(Integer.MIN_VALUE)
  }

  test("the MariaDB driver applies the configured fetch size") {
    val (connection, statement) = connectionReportingDriver("MariaDB Connector/J")
    new StarRocksDialect().createStatement(connection, 1000)
    verify(statement).setFetchSize(1000)
  }

  test("the MariaDB driver normalizes a non-positive fetch size to 1") {
    Seq(0, -1, Integer.MIN_VALUE).foreach { fetchSize =>
      val (connection, statement) = connectionReportingDriver("MariaDB Connector/J")
      new StarRocksDialect().createStatement(connection, fetchSize)
      verify(statement).setFetchSize(1)
    }
  }

  test("a null driver name falls back to the MySQL streaming idiom") {
    val (connection, statement) = connectionReportingDriver(null)
    new StarRocksDialect().createStatement(connection, 1000)
    verify(statement).setFetchSize(Integer.MIN_VALUE)
  }

  test("statements are created forward-only and read-only") {
    val (connection, _) = connectionReportingDriver("MariaDB Connector/J")
    new StarRocksDialect().createStatement(connection, 1000)
    verify(connection).createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)
  }
}
