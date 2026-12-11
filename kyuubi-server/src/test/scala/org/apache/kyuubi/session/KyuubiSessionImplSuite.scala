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
import org.apache.kyuubi.config.KyuubiConf.ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED

class KyuubiSessionImplSuite extends KyuubiFunSuite {

  import KyuubiSessionImpl.partitionServerOnly

  private val key = ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED.key

  test("clients cannot set the Impala impersonation flag") {
    val (dropped, kept) = partitionServerOnly(
      Map(
        key -> "false",
        "kyuubi.engine.profile" -> "impala",
        "kyuubi.engine.share.level" -> "USER"),
      jdbcEngine = true)
    assert(dropped === Map(key -> "false"))
    assert(kept === Map("kyuubi.engine.profile" -> "impala", "kyuubi.engine.share.level" -> "USER"))
  }

  test("clients cannot set the engine kerberos identity") {
    // kyuubi.engine.principal/keytab drive the child-process engine's UGI login: a client
    // choosing them would inject an attacker-picked identity into the engine process
    val conf = Map(
      "kyuubi.engine.principal" -> "attacker@EXAMPLE.COM",
      "kyuubi.engine.keytab" -> "/nfs/attacker/evil.keytab",
      "kyuubi.engine.jdbc.fetch.size" -> "100")
    val (dropped, kept) = partitionServerOnly(conf, jdbcEngine = false)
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
        "kyuubi.engine.jdbc.fetch.size" -> "100"),
      jdbcEngine = false)
    assert(dropped === Map("kyuubi.engine.security.enabled" -> "false"))
    assert(kept === Map("kyuubi.engine.jdbc.fetch.size" -> "100"))
  }

  test("server-only keys are matched ignoring case and surrounding spaces") {
    val (dropped, kept) =
      partitionServerOnly(Map(key.toUpperCase -> "false", s" $key " -> "no"), jdbcEngine = true)
    assert(dropped.size === 2)
    assert(kept.isEmpty)
  }

  test("a client configuration without server-only keys is kept as is") {
    val conf = Map("kyuubi.engine.profile" -> "impala", "kyuubi.engine.jdbc.fetch.size" -> "100")
    assert(partitionServerOnly(conf, jdbcEngine = false) === (Map.empty, conf))
  }

  test("clients cannot set jdbc connection settings or engine startup sql") {
    // these keys reach the engine process before any session-level check, so the server
    // drops them from the client overlay entirely
    val (dropped, kept) = partitionServerOnly(
      Map(
        "kyuubi.engine.jdbc.connection.url" -> "jdbc:mysql://evil:9030",
        "KYUUBI.ENGINE.JDBC.CONNECTION.USER" -> "attacker",
        " kyuubi.engine.jdbc.connection.password " -> "pw",
        "kyuubi.engine.jdbc.initialize.sql" -> "SELECT 1",
        "kyuubi.engine.jdbc.session.initialize.sql" -> "SELECT 2",
        "kyuubi.engine.jdbc.driver.class" -> "com.mysql.cj.jdbc.Driver",
        "use:database" -> "db",
        "kyuubi.engine.jdbc.fetch.size" -> "100"),
      jdbcEngine = true)
    assert(kept === Map("use:database" -> "db", "kyuubi.engine.jdbc.fetch.size" -> "100"))
    assert(dropped.size === 6)
    // a session of another engine keeps the documented client-facing jdbc settings
    val (droppedOther, keptOther) =
      partitionServerOnly(
        Map(
          "kyuubi.engine.jdbc.connection.url" -> "jdbc:postgresql://db:5432/x",
          "kyuubi.engine.jdbc.session.initialize.sql" -> "SET search_path TO y"),
        jdbcEngine = false)
    assert(droppedOther.isEmpty)
    assert(keptOther.size === 2)
  }

  test("clients cannot set the StarRocks impersonation flag") {
    val (dropped, kept) = partitionServerOnly(
      Map(
        "kyuubi.engine.jdbc.starrocks.impersonation.enabled" -> "true",
        "kyuubi.engine.jdbc.connection.provider" ->
          "org.apache.kyuubi.engine.jdbc.starrocks.StarRocksConnectionProvider",
        "kyuubi.engine.profile" -> "starrocks"),
      jdbcEngine = true)
    assert(kept === Map("kyuubi.engine.profile" -> "starrocks"))
    assert(dropped.size === 2)
  }

  test("clients cannot shape the engine JVM: java options, classpath and memory are server-only") {
    val (dropped, kept) = partitionServerOnly(
      Map(
        "kyuubi.engine.jdbc.java.options" -> "-Djavax.net.debug=all",
        "kyuubi.engine.jdbc.extra.classpath" -> "/tmp/evil",
        "kyuubi.engine.jdbc.memory" -> "8g",
        "use:database" -> "db"),
      jdbcEngine = true)
    assert(kept === Map("use:database" -> "db"))
    assert(dropped.size === 3)
  }

  test("engine environment variables stay client-settable (upstream behavior)") {
    // kyuubi.engineEnv.* is a documented client-facing feature of the other engines; this
    // PR no longer drops it from the client overlay
    val conf = Map(
      "kyuubi.engineEnv.SECRET" -> "leak",
      "kyuubi.engineenv.PATH" -> "/tmp/evil",
      "kyuubi.engine.jdbc.fetch.size" -> "50")
    assert(partitionServerOnly(conf, jdbcEngine = false) === (Map.empty, conf))
  }
}
