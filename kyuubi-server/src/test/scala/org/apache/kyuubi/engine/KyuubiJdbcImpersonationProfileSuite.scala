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

package org.apache.kyuubi.engine

import java.sql.{DriverManager, SQLException}

import org.apache.kyuubi.WithKyuubiServer
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf._
import org.apache.kyuubi.metrics.MetricsConf.METRICS_PROMETHEUS_PORT
import org.apache.kyuubi.operation.HiveJDBCTestHelper

/**
 * End-to-end guard for the server-side impersonation policy: the JDBC engine type arrives
 * from an engine profile (the path where client-supplied settings used to slip through),
 * the impersonation flag comes from the same profile, and a client connection setting must
 * fail the session before any engine launches.
 */
class KyuubiJdbcImpersonationProfileSuite extends WithKyuubiServer with HiveJDBCTestHelper {

  private val profileName = "sr_imp_it"
  private val profilePrefix = s"kyuubi.engine.profile.$profileName"
  private val typoProfile = "sr_typo_it"

  override protected lazy val conf: KyuubiConf = {
    val serverConf = KyuubiConf()
      .set(METRICS_PROMETHEUS_PORT, 0)
      .set(ENGINE_TYPE, "SPARK_SQL")
      .set(ENGINE_SHARE_LEVEL, "USER")
      .set(ENGINE_IDLE_TIMEOUT, 60000L)
      // one connection per user: a rejected session must give its slot back, or the next
      // attempt is refused by the limiter instead of reaching the policy
      .set(SERVER_LIMIT_CONNECTIONS_PER_USER, 1)
    serverConf
      .set(s"$profilePrefix.type", "JDBC")
      .set(
        s"$profilePrefix.conf.${ENGINE_JDBC_CONNECTION_URL.key}",
        "jdbc:mariadb://fe.invalid:9030/db")
      .set(s"$profilePrefix.conf.${ENGINE_JDBC_SHORT_NAME.key}", "starrocks")
      .set(
        s"$profilePrefix.conf.${ENGINE_JDBC_CONNECTION_PROVIDER.key}",
        "org.apache.kyuubi.engine.jdbc.starrocks.StarRocksConnectionProvider")
      .set(s"$profilePrefix.conf.${ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED.key}", "true")
    // the same engine with an operator typo in the flag
    serverConf
      .set(s"kyuubi.engine.profile.$typoProfile.type", "JDBC")
      .set(
        s"kyuubi.engine.profile.$typoProfile.conf" +
          s".${ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED.key}",
        "tru")
  }

  override protected def jdbcUrl: String = getJdbcUrl

  private def guard(key: String): String =
    s"session settings [$key] are managed by the server"

  // the message is matched on a part the Hive client's own echo of the JDBC URL cannot
  // contain: the bracketed key list, or the invalid-boolean report
  private def assertRejected(settings: Map[String, String], message: String): Unit = {
    val sessionCount = server.backendService.sessionManager.getActiveUserSessionCount
    val error = intercept[SQLException] {
      withSessionConf(Map.empty)(settings)(Map.empty) {
        DriverManager.getConnection(jdbcUrlWithConf, user, password).close()
      }
    }
    assert(error.getMessage.contains(message), error.getMessage)
    // the failed session must not hold the slot: the count is back and the same rejection
    // is reached again - a leaked slot would answer with the limiter's error this time
    assert(server.backendService.sessionManager.getActiveUserSessionCount === sessionCount)
    val again = intercept[SQLException] {
      withSessionConf(Map.empty)(settings)(Map.empty) {
        DriverManager.getConnection(jdbcUrlWithConf, user, password).close()
      }
    }
    assert(again.getMessage.contains(message), again.getMessage)
  }

  test("a profile-selected JDBC engine rejects client connection settings before launch") {
    assertRejected(
      Map(
        ENGINE_PROFILE.key -> profileName,
        "kyuubi.engine.jdbc.connection.url" -> "jdbc:mariadb://evil:9030/db"),
      guard("kyuubi.engine.jdbc.connection.url"))
  }

  test("a client cannot opt out of the profile's impersonation flag") {
    // the flag lives in the profile: the client's `false` is dropped, the session still
    // resolves to an impersonated JDBC engine, and the forbidden setting is still rejected
    assertRejected(
      Map(
        ENGINE_PROFILE.key -> profileName,
        ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED.key -> "false",
        "kyuubi.engine.jdbc.connection.url" -> "jdbc:mariadb://evil:9030/db"),
      guard("kyuubi.engine.jdbc.connection.url"))
  }

  test("a flag that is not a boolean rejects the session instead of resolving to a default") {
    // the typo sits in the profile: the server default is off, and a fallback to it would
    // launch a plain engine that connects with its own account
    assertRejected(
      Map(ENGINE_PROFILE.key -> typoProfile),
      s"Server setting is not a valid boolean for JDBC impersonation: " +
        s"${ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED.key}='tru'")
  }

  test("an impersonated JDBC engine rejects a client that turns off the engine port auth") {
    // the process performing the switch is the operator's: a client must not choose how its
    // port is authenticated, and a silently dropped setting would leave the client believing
    // it had turned the protection off
    assertRejected(
      Map(
        ENGINE_PROFILE.key -> profileName,
        "kyuubi.engine.security.enabled" -> "false"),
      guard("kyuubi.engine.security.enabled"))
  }
}
