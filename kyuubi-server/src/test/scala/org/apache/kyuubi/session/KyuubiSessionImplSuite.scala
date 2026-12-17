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
package org.apache.kyuubi.session

import org.apache.kyuubi.KyuubiFunSuite
import org.apache.kyuubi.config.KyuubiConf.{ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED, ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, ENGINE_TYPE}
import org.apache.kyuubi.config.KyuubiReservedKeys.KYUUBI_SESSION_HANDLE_KEY

class KyuubiSessionImplSuite extends KyuubiFunSuite {

  import KyuubiSessionImpl._

  private val srFlag = ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED.key
  private val impalaFlag = ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED.key

  test("clients cannot set the impersonation flags, whatever the engine") {
    // both flags are operator-only: a client must neither enable nor disable the switch,
    // regardless of how the engine type happens to be resolved - a client's `false` used to
    // disable impersonation when JDBC came from a profile or the server default
    Seq("SPARK_SQL", "JDBC").foreach { engineType =>
      val conf = Map(
        ENGINE_TYPE.key -> engineType,
        srFlag -> "false",
        impalaFlag.toUpperCase -> "true",
        s" $impalaFlag " -> "no",
        "kyuubi.engine.profile" -> "sr")
      val (dropped, kept) = partitionServerOnly(conf)
      assert(kept === Map(ENGINE_TYPE.key -> engineType, "kyuubi.engine.profile" -> "sr"))
      assert(dropped.size === 3)
    }
  }

  test("clients cannot set the engine kerberos identity") {
    // kyuubi.engine.principal/keytab drive the child-process engine's UGI login: a client
    // choosing them would inject an attacker-picked identity into the engine process
    val conf = Map(
      "kyuubi.engine.principal" -> "attacker@EXAMPLE.COM",
      "kyuubi.engine.keytab" -> "/nfs/attacker/evil.keytab",
      "kyuubi.engine.jdbc.fetch.size" -> "100")
    val (dropped, kept) = partitionServerOnly(conf)
    assert(dropped === Map(
      "kyuubi.engine.principal" -> "attacker@EXAMPLE.COM",
      "kyuubi.engine.keytab" -> "/nfs/attacker/evil.keytab"))
    assert(kept === Map("kyuubi.engine.jdbc.fetch.size" -> "100"))
  }

  test("clients cannot turn off the engine frontend authentication") {
    // kyuubi.engine.security.enabled guards the engine port itself: a client turning it off
    // would open the engine to unauthenticated access as any claimed user
    val (dropped, kept) = partitionServerOnly(
      Map(
        "kyuubi.engine.security.enabled" -> "false",
        "kyuubi.engine.jdbc.fetch.size" -> "100"))
    assert(dropped === Map("kyuubi.engine.security.enabled" -> "false"))
    assert(kept === Map("kyuubi.engine.jdbc.fetch.size" -> "100"))
  }

  test("server-only keys are matched ignoring case and surrounding spaces") {
    val (dropped, kept) =
      partitionServerOnly(Map(srFlag.toUpperCase -> "false", s" $srFlag " -> "no"))
    assert(dropped.size === 2)
    assert(kept.isEmpty)
  }

  test("a client configuration without server-only keys is kept as is") {
    val conf = Map("kyuubi.engine.profile" -> "impala", "kyuubi.engine.jdbc.fetch.size" -> "100")
    assert(partitionServerOnly(conf) === (Map.empty, conf))
  }

  test("plain JDBC sessions keep the documented client-facing settings") {
    // the JDBC family is not dropped wholesale anymore: without impersonation these are
    // the documented per-session settings of every JDBC backend, and Spark keeps its
    // documented engineEnv feature; the forbidden-key guard only fires when the session
    // resolves to an impersonated JDBC engine (no flags - no guard), which the profile
    // end-to-end suite exercises
    val conf = Map(
      "kyuubi.engine.jdbc.connection.url" -> "jdbc:postgresql://db:5432/x",
      "kyuubi.engine.jdbc.session.initialize.sql" -> "SET search_path TO y",
      "kyuubi.engineEnv.SPARK_DRIVER_MEMORY" -> "4g",
      "kyuubi.engine.profile" -> "pg")
    assert(partitionServerOnly(conf) === (Map.empty, conf))
  }

  test("impersonated JDBC sessions reject the connection and launch families") {
    Seq(
      "kyuubi.engine.jdbc.connection.url",
      "kyuubi.engine.jdbc.connection.PASSWORD ",
      "kyuubi.engine.jdbc.driver.class",
      "kyuubi.engine.jdbc.type",
      "kyuubi.engine.jdbc.initialize.sql",
      "kyuubi.engine.jdbc.session.initialize.sql",
      "kyuubi.engine.jdbc.java.options",
      "kyuubi.engine.jdbc.extra.classpath",
      "kyuubi.engine.jdbc.memory",
      "kyuubi.engine.jdbc.deploy.mode",
      "kyuubi.session.engine.jdbc.main.resource",
      "kyuubi.engineEnv.JAVA_TOOL_OPTIONS",
      " kyuubi.engineenv.LD_PRELOAD ").foreach { key =>
      assert(matchesImpersonatedJdbcFamily(key), key)
    }
    Seq(
      "kyuubi.engine.jdbc.fetch.size",
      "kyuubi.engine.jdbc.metadata.operation.timeout",
      "kyuubi.engine.profile",
      "use:database").foreach { key =>
      assert(!matchesImpersonatedJdbcFamily(key), key)
    }
    val conf = Map("kyuubi.engine.jdbc.connection.url" -> "jdbc:mariadb://evil:9030")
    assert(forbiddenJdbcClientKeys(conf) === Set("kyuubi.engine.jdbc.connection.url"))
  }

  test("the engine session overlay keeps plain JDBC settings and injects the flags") {
    val connectionUrl = "kyuubi.engine.jdbc.connection.url"
    val optimized = Map(
      "kyuubi.engine.jdbc.session.initialize.sql" -> "SET search_path TO y",
      connectionUrl -> "jdbc:postgresql://db:5432/x",
      srFlag -> "false",
      impalaFlag -> "false")
    // plain JDBC: nothing is stripped, only the server-resolved flags are injected
    val plain = assembleEngineSessionOverlay(
      optimized,
      "handle1",
      jdbcEngineRequested = true,
      Map(srFlag -> "false", impalaFlag -> "false"))
    assert(plain(connectionUrl) === "jdbc:postgresql://db:5432/x")
    assert(plain("kyuubi.engine.jdbc.session.initialize.sql") === "SET search_path TO y")
    assert(plain(srFlag) === "false")
    // impersonated: the protected settings are stripped, the flags stay authoritative
    val impersonated = assembleEngineSessionOverlay(
      optimized,
      "handle2",
      jdbcEngineRequested = true,
      Map(srFlag -> "true", impalaFlag -> "false"))
    assert(!impersonated.contains(connectionUrl))
    assert(!impersonated.contains("kyuubi.engine.jdbc.session.initialize.sql"))
    assert(impersonated(srFlag) === "true")
    assert(impersonated(impalaFlag) === "false")
    // a non-JDBC session passes through untouched except the handle
    val other = assembleEngineSessionOverlay(
      Map("kyuubi.engineEnv.SPARK_DRIVER_MEMORY" -> "4g"),
      "handle3",
      jdbcEngineRequested = false,
      Map.empty)
    assert(other === Map(
      "kyuubi.engineEnv.SPARK_DRIVER_MEMORY" -> "4g",
      KYUUBI_SESSION_HANDLE_KEY -> "handle3"))
  }

  test("the dialect key is not a protected key: it does not exist") {
    // the dialect follows kyuubi.engine.jdbc.type; a registered-but-dead key in the lists
    // would only confuse readers
    assert(!matchesImpersonatedJdbcFamily("kyuubi.engine.jdbc.dialect"))
  }

  test("the jdbc engine type resolves in the Kyuubi precedence") {
    // advisor overlay > client > engine profile > server default
    val profileJdbc = Some(Map(ENGINE_TYPE.key -> "JDBC"))
    assert(resolveJdbcEngine(Map.empty, Map.empty, profileJdbc, "SPARK_SQL"))
    assert(!resolveJdbcEngine(
      Map.empty,
      Map(ENGINE_TYPE.key -> "SPARK_SQL"),
      profileJdbc,
      "SPARK_SQL"))
    assert(resolveJdbcEngine(
      Map(ENGINE_TYPE.key -> "JDBC"),
      Map(ENGINE_TYPE.key -> "SPARK_SQL"),
      None,
      "SPARK_SQL"))
    assert(resolveJdbcEngine(Map.empty, Map.empty, None, "JDBC"))
    assert(resolveJdbcEngine(Map.empty, Map(ENGINE_TYPE.key -> " jdbc "), None, "SPARK_SQL"))
    assert(!resolveJdbcEngine(Map.empty, Map(ENGINE_TYPE.key -> " spark_sql "), None, "JDBC"))
  }

  test("the server impersonation flags resolve in the Kyuubi precedence") {
    val profile = Some(Map(srFlag -> "true", impalaFlag -> "false"))
    assert(resolveServerFlag(
      Map.empty,
      profile,
      ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED,
      serverDefault = false))
    assert(!resolveServerFlag(
      Map.empty,
      profile,
      ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED,
      serverDefault = true))
    // the overlay wins over the profile, the profile over the server default
    assert(!resolveServerFlag(
      Map(srFlag -> "false"),
      profile,
      ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED,
      serverDefault = true))
    assert(resolveServerFlag(
      Map.empty,
      None,
      ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED,
      serverDefault = true))
  }
}
