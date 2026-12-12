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
package org.apache.kyuubi.engine.jdbc.starrocks

import java.sql.{Connection, DriverManager, SQLException}

import scala.collection.JavaConverters._

import org.apache.kyuubi.config.KyuubiConf.{ENGINE_JDBC_CONNECTION_PASSWORD, ENGINE_JDBC_CONNECTION_PROVIDER, ENGINE_JDBC_CONNECTION_USER, ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED}
import org.apache.kyuubi.engine.jdbc.mysql.MySQL8ConnectionProvider
import org.apache.kyuubi.operation.{HiveJDBCTestHelper, TClientTestUtils}
import org.apache.kyuubi.shaded.hive.service.rpc.thrift.{TOpenSessionReq, TProtocolVersion, TStatusCode}
import org.apache.kyuubi.util.JdbcUtils

/**
 * Runs the JDBC engine against a StarRocks container with impersonation enabled: the engine
 * connects as the dedicated `svc` account, every session must run as its own user via the
 * EXECUTE AS switch.
 */
class StarRocksImpersonationSuite extends WithStarRocksEngine with HiveJDBCTestHelper {

  private val SVC = "svc"
  private val ALICE = "alice"
  private val BOB = "bob"
  private val CAROL = "carol"
  private val TEST_DB = "sr_impersonation_suite"

  override def withKyuubiConf: Map[String, String] = super.withKyuubiConf +
    (ENGINE_JDBC_CONNECTION_PROVIDER.key -> classOf[StarRocksConnectionProvider].getName) +
    (ENGINE_JDBC_CONNECTION_USER.key -> SVC) +
    (ENGINE_JDBC_CONNECTION_PASSWORD.key -> "svc123") +
    (ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED.key -> "true")

  override protected def jdbcUrl: String = jdbcConnectionUrl

  override def afterAll(): Unit = {
    try super.afterAll()
    finally {
      // the fixture leaves entries in system properties and the static engine conf; clear
      // them so later suites in the same JVM keep their own configuration
      val keys = Seq(
        ENGINE_JDBC_CONNECTION_PROVIDER.key,
        ENGINE_JDBC_CONNECTION_USER.key,
        ENGINE_JDBC_CONNECTION_PASSWORD.key,
        ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED.key)
      keys.foreach(System.clearProperty)
      keys.foreach(kyuubiConf.unset)
    }
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    setupStarRocks()
  }

  private def withRootConnection[T](f: Connection => T): T = {
    Class.forName(MySQL8ConnectionProvider.driverClass)
    JdbcUtils.withCloseable(DriverManager.getConnection(feJdbcUrl, "root", ""))(f)
  }

  private def setupStarRocks(): Unit = withRootConnection { connection =>
    val statement = connection.createStatement()
    try {
      Seq(
        s"CREATE DATABASE IF NOT EXISTS $TEST_DB",
        s"CREATE TABLE IF NOT EXISTS $TEST_DB.impersonated (id INT) DUPLICATE KEY(id) " +
          "DISTRIBUTED BY HASH(id) BUCKETS 3 PROPERTIES(\"replication_num\" = \"1\")",
        s"CREATE USER IF NOT EXISTS '$SVC'@'%' IDENTIFIED BY 'svc123'",
        s"CREATE USER IF NOT EXISTS '$ALICE'@'%' IDENTIFIED BY 'alice123'",
        s"CREATE USER IF NOT EXISTS '$BOB'@'%' IDENTIFIED BY 'bob123'",
        s"CREATE USER IF NOT EXISTS '$CAROL'@'%' IDENTIFIED BY 'carol123'",
        // the engine connects as svc; alice and carol may be delegated to, bob deliberately
        // may not: opening a session as bob must fail (svc is deliberately NOT a superuser)
        s"GRANT IMPERSONATE ON USER '$ALICE'@'%' TO USER '$SVC'@'%'",
        s"GRANT IMPERSONATE ON USER '$CAROL'@'%' TO USER '$SVC'@'%'",
        // carol deliberately gets no grant on the test table; StarRocks 3.3 has no
        // database-level SELECT grant, so the grant is on the table
        s"GRANT SELECT ON TABLE $TEST_DB.impersonated TO USER '$ALICE'@'%'")
        .foreach(statement.execute)
    } finally {
      statement.close()
    }
  }

  /** Opens an engine session as the given user, with optional client session conf. */
  private def engineSession(
      userName: String,
      pwd: String,
      sessionConf: Map[String, String] = Map.empty): Connection = {
    Class.forName("org.apache.kyuubi.jdbc.KyuubiHiveDriver")
    val confStr = sessionConf.map(kv => kv._1 + "=" + kv._2).mkString(";", ";", "")
    DriverManager.getConnection(jdbcConnectionUrl.stripSuffix(";") + confStr, userName, pwd)
  }

  test("starrocks impersonation - the session runs as its user") {
    JdbcUtils.withCloseable(engineSession(ALICE, "alice123")) { connection =>
      val statement = connection.createStatement()
      val resultSet = statement.executeQuery("SELECT CURRENT_USER()")
      assert(resultSet.next())
      assert(resultSet.getString(1) === s"'$ALICE'@'%'")
      // the backend grants follow the impersonated user: alice was granted the table
      val granted = statement.executeQuery(s"SELECT * FROM $TEST_DB.impersonated")
      assert(!granted.next())
    }
  }

  test("starrocks impersonation - the backend ACL applies to the impersonated user") {
    JdbcUtils.withCloseable(engineSession(CAROL, "carol123")) { connection =>
      val statement = connection.createStatement()
      val resultSet = statement.executeQuery("SELECT CURRENT_USER()")
      assert(resultSet.next())
      assert(resultSet.getString(1) === s"'$CAROL'@'%'")
      // carol may open a session but was granted nothing: the SELECT is denied to her,
      // although the underlying connection belongs to svc
      val denied =
        intercept[SQLException](statement.executeQuery(s"SELECT * FROM $TEST_DB.impersonated"))
      assert(denied.getMessage.nonEmpty)
    }
  }

  test("starrocks impersonation - a user without the IMPERSONATE grant cannot open a session") {
    val hostAndPort = jdbcUrl.stripPrefix("jdbc:hive2://").split("/;").head
    TClientTestUtils.withThriftClient(hostAndPort, None) { client =>
      val request = new TOpenSessionReq(TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V11)
      request.setUsername(BOB)
      request.setPassword("bob123")
      val response = client.OpenSession(request)
      assert(response.getStatus.getStatusCode === TStatusCode.ERROR_STATUS)
      assert(response.getStatus.getErrorMessage.nonEmpty)
    }
  }

  test("starrocks impersonation - client session conf may not override connection settings") {
    // the Kyuubi Hive driver drops engine-conf keys from the URL session vars, so send the
    // OpenSession configuration the way the Kyuubi server would - over raw thrift
    val hostAndPort = jdbcUrl.stripPrefix("jdbc:hive2://").split("/;").head
    TClientTestUtils.withThriftClient(hostAndPort, None) { client =>
      val request = new TOpenSessionReq(TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V11)
      request.setUsername(ALICE)
      request.setPassword("alice123")
      request.setConfiguration(
        Map("kyuubi.engine.jdbc.connection.user" -> "root").asJava)
      val response = client.OpenSession(request)
      assert(response.getStatus.getStatusCode === TStatusCode.ERROR_STATUS)
      assert(response.getStatus.getErrorMessage.contains("kyuubi.engine.jdbc.connection.user"))
    }
  }
}
