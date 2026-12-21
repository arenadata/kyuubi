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
package org.apache.kyuubi.engine.jdbc.session

import org.apache.kyuubi.KyuubiFunSuite
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf.{ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED, ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED}

class JdbcSessionImplSuite extends KyuubiFunSuite {

  import JdbcSessionImpl._

  test("session settings of the connection and session-SQL families are protected") {
    Seq(
      "kyuubi.engine.jdbc.connection.url",
      "kyuubi.engine.jdbc.connection.PASSWORD ",
      "kyuubi.engine.jdbc.driver.class",
      "kyuubi.engine.jdbc.type",
      "kyuubi.engine.jdbc.initialize.sql",
      "kyuubi.engine.jdbc.session.initialize.sql").foreach { key =>
      assert(protectedSessionConfKeys(Map(key -> "x")).nonEmpty, key)
    }
    assert(protectedSessionConfKeys(Map(
      "kyuubi.engine.jdbc.fetch.size" -> "100",
      "use:database" -> "db")).isEmpty)
    // the impersonation flags are checked as a mode mismatch instead
    assert(protectedSessionConfKeys(Map(
      ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED.key -> "true")).isEmpty)
    // keys are normalized for the message, values are not carried into it
    assert(protectedSessionConfKeys(Map(
      "kyuubi.engine.jdbc.connection.url" -> "jdbc:mariadb://secret",
      "KYUUBI.ENGINE.JDBC.TYPE" -> "starrocks ")) ===
      Seq("kyuubi.engine.jdbc.connection.url", "kyuubi.engine.jdbc.type"))
  }

  test("an impersonation mode mismatch is detected in both directions") {
    val engineOn = KyuubiConf(false)
      .set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, true)
    val engineOff = KyuubiConf(false)
      .set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, false)
      .set(ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED, false)
    // a session must not downgrade a prestarted impersonating engine
    assert(impersonationModeMismatches(
      Map(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED.key -> "false"),
      engineOn).nonEmpty)
    // and must not silently enable the switch on a plain engine
    assert(impersonationModeMismatches(
      Map(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED.key -> "true"),
      engineOff).nonEmpty)
    // agreeing and absent values pass
    assert(impersonationModeMismatches(
      Map(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED.key -> " true "),
      engineOn).isEmpty)
    assert(impersonationModeMismatches(Map.empty, engineOn).isEmpty)
    // an empty or non-boolean value is not a valid mode statement: treating it as a no-op
    // would let it overwrite the engine's valid flag below - it fails closed instead
    assert(impersonationModeMismatches(
      Map(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED.key -> "yes"),
      engineOn).nonEmpty)
    assert(impersonationModeMismatches(
      Map(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED.key -> ""),
      engineOn).nonEmpty)
  }

  test("the JDBC session manager rejects both impersonation mechanisms at once") {
    val manager = new JdbcSessionManager
    val e = intercept[IllegalArgumentException](manager.initialize(KyuubiConf(false)
      .set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, true)
      .set(ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED, true)))
    assert(e.getMessage.contains("different impersonation mechanisms"))
  }
}
