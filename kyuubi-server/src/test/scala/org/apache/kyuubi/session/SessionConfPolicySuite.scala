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
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf.{ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED, ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, ENGINE_TYPE}
import org.apache.kyuubi.config.KyuubiReservedKeys.KYUUBI_SESSION_HANDLE_KEY

class SessionConfPolicySuite extends KyuubiFunSuite {

  import SessionConfPolicy._

  private val srFlag = ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED.key
  private val impalaFlag = ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED.key

  // the client conf reaches the policy the way the session builds it: without the
  // unconditionally server-only keys
  private def decision(
      normalizedConf: Map[String, String] = Map.empty,
      confOverlay: Map[String, String] = Map.empty,
      profileConf: Option[Map[String, String]] = None,
      sessionConf: KyuubiConf = KyuubiConf(false)): SessionConfDecision = {
    val (_, clientConf) = partitionServerOnly(normalizedConf)
    SessionConfPolicy.decide(
      normalizedConf = normalizedConf,
      clientConf = clientConf,
      confOverlay = confOverlay,
      profileConf = profileConf,
      sessionConf = sessionConf)
  }

  // the shortcut of the tests about the impersonation policy: a JDBC session
  private def jdbcDecision(
      normalizedConf: Map[String, String] = Map.empty,
      confOverlay: Map[String, String] = Map.empty,
      profileConf: Option[Map[String, String]] = None,
      sessionConf: KyuubiConf = KyuubiConf(false)): SessionConfDecision =
    decision(
      normalizedConf = normalizedConf + (ENGINE_TYPE.key -> "JDBC"),
      confOverlay = confOverlay,
      profileConf = profileConf,
      sessionConf = sessionConf)

  test("forbidden keys are checked against the normalized client configuration") {
    // server-only settings are removed before the advisor sees the client conf; the
    // guard must still check every protected key the client supplied
    val key = "kyuubi.engine.security.enabled"
    val result = SessionConfPolicy.decide(
      normalizedConf = Map(key -> "false"),
      clientConf = Map.empty,
      confOverlay = Map.empty,
      profileConf = Some(Map(ENGINE_TYPE.key -> "JDBC", srFlag -> "true")),
      sessionConf = KyuubiConf(false))
    assert(result.forbiddenKeys === Set(key))
  }

  test("protected settings supplied by the profile or advisor are not client violations") {
    // only what the client sent is a violation; the trusted sources are handled by the
    // overlay assembly instead
    val fromProfile = Map(
      "kyuubi.engine.jdbc.connection.password" -> "x",
      "kyuubi.engine.jdbc.driver.class" -> "com.mysql.cj.jdbc.Driver")
    val fromAdvisor = Map("kyuubi.engine.jdbc.connection.url" -> "jdbc:mysql://sr-fe:9030")
    val profile = Some(Map(ENGINE_TYPE.key -> "JDBC", srFlag -> "true") ++ fromProfile)
    val client = Map("kyuubi.engine.jdbc.fetch.size" -> "100")
    val result = decision(
      normalizedConf = client,
      confOverlay = fromAdvisor,
      profileConf = profile)
    assert(result.impersonating)
    assert(result.forbiddenKeys === Set.empty)
    // the optimized conf of this session: profile defaults, then client, then the advisor.
    // Every protected setting of the trusted sources is left out; the engine type stays:
    // `kyuubi.engine.type` selects the engine, only `kyuubi.engine.jdbc.type` is protected
    val optimized = profile.get ++ client ++ fromAdvisor
    val overlay = assembleEngineSessionOverlay(optimized, "handle1", result)
    assert(overlay === Map(
      "kyuubi.engine.jdbc.fetch.size" -> "100",
      ENGINE_TYPE.key -> "JDBC",
      srFlag -> "true",
      KYUUBI_SESSION_HANDLE_KEY -> "handle1"))
  }

  test("non-JDBC decisions do not read JDBC impersonation defaults") {
    // a server default that fails to parse must not surface on a session that never
    // reads the flag
    val conf = KyuubiConf(false).set(srFlag, "not-a-boolean")
    val result = decision(
      normalizedConf = Map(ENGINE_TYPE.key -> "SPARK_SQL"),
      profileConf = Some(Map(impalaFlag -> "true")),
      sessionConf = conf)
    assert(!result.jdbcEngineRequested)
    assert(result.impersonationConf === Map.empty)
    assert(result.forbiddenKeys === Set.empty)
    assert(result.resolvedFlagValues === Map.empty)
    assert(result.invalidFlagValues === Map.empty)
  }

  test("the decision keeps its flags, sorted flag names and violations after config changes") {
    val conf = KyuubiConf(false)
      .set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, true)
      .set(ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED, true)
    val result = decision(
      normalizedConf = Map(
        ENGINE_TYPE.key -> "JDBC",
        " KYUUBI.ENGINE.JDBC.CONNECTION.PASSWORD " -> "x",
        "kyuubi.engine.jdbc.connection.user" -> "root",
        "kyuubi.engineEnv.JAVA_TOOL_OPTIONS" -> "-agentlib:evil"),
      sessionConf = conf)
    conf
      .set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, false)
      .set(ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED, false)
      .set(ENGINE_TYPE, "SPARK_SQL")
    assert(result.impersonationConf === Map(srFlag -> "true", impalaFlag -> "true"))
    assert(result.flagNames === Seq(impalaFlag, srFlag))
    assert(result.forbiddenKeys === Set(
      "kyuubi.engine.jdbc.connection.password",
      "kyuubi.engine.jdbc.connection.user",
      "kyuubi.engineenv.java_tool_options"))
  }

  test("only impersonated JDBC sessions reject protected client settings") {
    val key = "kyuubi.engine.jdbc.connection.url"
    // engine x server flag: the guard needs both
    Seq("SPARK_SQL", "JDBC").foreach { engineType =>
      Seq(false, true).foreach { flag =>
        val result = decision(
          normalizedConf = Map(ENGINE_TYPE.key -> engineType, key -> "jdbc:postgresql://db:5432/x"),
          sessionConf = KyuubiConf(false).set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, flag))
        val rejecting = engineType == "JDBC" && flag
        assert(
          result.forbiddenKeys === (if (rejecting) Set(key) else Set.empty),
          s"$engineType $flag")
        assert(
          result.impersonationConf ===
            (if (rejecting) Map(srFlag -> "true") else Map.empty),
          s"$engineType $flag")
      }
    }
  }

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

  test("only the impersonation flags are server-only for every engine") {
    // the engine identity keys shape the process that performs the switch: they belong to
    // the impersonated JDBC engine's forbidden launch family below. For the other engines
    // this change must stay invisible, so nothing else is dropped here
    val conf = Map(
      "kyuubi.engine.principal" -> "attacker@EXAMPLE.COM",
      "kyuubi.engine.keytab" -> "/nfs/attacker/evil.keytab",
      "kyuubi.engine.security.enabled" -> "false",
      "kyuubi.engine.jdbc.fetch.size" -> "100")
    assert(partitionServerOnly(conf) === (Map.empty, conf))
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
    val result = decision(
      normalizedConf = conf + (ENGINE_TYPE.key -> "JDBC"),
      profileConf = Some(Map(ENGINE_TYPE.key -> "JDBC")))
    assert(result.jdbcEngineRequested)
    assert(!result.impersonating)
    assert(result.forbiddenKeys === Set.empty)
  }

  test("impersonated JDBC sessions reject the connection and launch families") {
    val conf = KyuubiConf(false).set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, true)
    // normalized for the message: case and surrounding spaces do not matter
    val rejected = Map(
      "kyuubi.engine.jdbc.connection.url" -> "jdbc:mysql://sr-fe:9030",
      "kyuubi.engine.jdbc.connection.PASSWORD " -> "x",
      "kyuubi.engine.jdbc.driver.class" -> "com.mysql.cj.jdbc.Driver",
      "kyuubi.engine.jdbc.type" -> "starrocks",
      "kyuubi.engine.jdbc.initialize.sql" -> "SET x = 1",
      "kyuubi.engine.jdbc.session.initialize.sql" -> "SET y = 2",
      "kyuubi.engine.jdbc.java.options" -> "-Dx=1",
      "kyuubi.engine.jdbc.extra.classpath" -> "/tmp/evil.jar",
      "kyuubi.engine.jdbc.memory" -> "4g",
      "kyuubi.engine.jdbc.deploy.mode" -> "local",
      "kyuubi.session.engine.jdbc.main.resource" -> "/tmp/evil.jar",
      // the switch runs in the engine process: its Kerberos identity and the authentication
      // of its port are the operator's choice, not a client's
      "kyuubi.engine.principal" -> "kyuubi@EXAMPLE.COM",
      "kyuubi.engine.keytab" -> "/etc/kyuubi/kyuubi.keytab",
      " KYUUBI.ENGINE.SECURITY.ENABLED " -> "false",
      "kyuubi.engineEnv.JAVA_TOOL_OPTIONS" -> "-agentlib:evil",
      " kyuubi.engineenv.LD_PRELOAD " -> "/tmp/evil.so")
    val result = jdbcDecision(normalizedConf = rejected, sessionConf = conf)
    assert(
      result.forbiddenKeys === rejected.keys.map(_.trim.toLowerCase(java.util.Locale.ROOT)).toSet)
    // the documented client-facing settings of a JDBC engine are not protected
    val allowed = Map(
      "kyuubi.engine.jdbc.fetch.size" -> "100",
      "kyuubi.engine.jdbc.metadata.operation.timeout" -> "10",
      "kyuubi.engine.profile" -> "sr",
      "use:database" -> "db")
    assert(
      jdbcDecision(normalizedConf = allowed, sessionConf = conf).forbiddenKeys === Set.empty)
  }

  test("the engine session overlay keeps plain JDBC settings and injects the flags") {
    val connectionUrl = "kyuubi.engine.jdbc.connection.url"
    val optimized = Map(
      "kyuubi.engine.jdbc.session.initialize.sql" -> "SET search_path TO y",
      connectionUrl -> "jdbc:postgresql://db:5432/x")
    // plain JDBC: no flag is active on the server, so the overlay is the base one plus the
    // handle - no flag values travel to a plain engine
    val plain = assembleEngineSessionOverlay(optimized, "handle1", jdbcDecision())
    assert(plain === optimized ++ Map(KYUUBI_SESSION_HANDLE_KEY -> "handle1"))
    // impersonated: the protected settings are stripped and the active flag is injected
    val impersonated = assembleEngineSessionOverlay(
      optimized,
      "handle2",
      jdbcDecision(profileConf = Some(Map(srFlag -> "true"))))
    assert(!impersonated.contains(connectionUrl))
    assert(!impersonated.contains("kyuubi.engine.jdbc.session.initialize.sql"))
    assert(impersonated(srFlag) === "true")
    assert(!impersonated.contains(impalaFlag))
    // a non-JDBC session passes through untouched except the handle
    val other = assembleEngineSessionOverlay(
      Map("kyuubi.engineEnv.SPARK_DRIVER_MEMORY" -> "4g"),
      "handle3",
      decision(profileConf = Some(Map(impalaFlag -> "true"))))
    assert(other === Map(
      "kyuubi.engineEnv.SPARK_DRIVER_MEMORY" -> "4g",
      KYUUBI_SESSION_HANDLE_KEY -> "handle3"))
  }

  test("the engine session overlay carries the engine identity only without impersonation") {
    // an engine profile may legitimately set the engine's Kerberos identity and port
    // authentication: they shape the launch, and under impersonation a second copy in
    // OpenSession would trip the engine-side guard - the engine already runs with them
    val optimized = Map(
      "kyuubi.engine.principal" -> "kyuubi@EXAMPLE.COM",
      "kyuubi.engine.keytab" -> "/etc/kyuubi/kyuubi.keytab",
      "kyuubi.engine.security.enabled" -> "true",
      "kyuubi.engine.jdbc.fetch.size" -> "100")
    val identity = Seq(
      "kyuubi.engine.principal",
      "kyuubi.engine.keytab",
      "kyuubi.engine.security.enabled")
    val plain = assembleEngineSessionOverlay(optimized, "handle1", jdbcDecision())
    assert(plain === optimized ++ Map(KYUUBI_SESSION_HANDLE_KEY -> "handle1"))
    val impersonated = assembleEngineSessionOverlay(
      optimized,
      "handle2",
      jdbcDecision(sessionConf =
        KyuubiConf(false).set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, true)))
    assert(impersonated === (optimized -- identity) ++
      Map(srFlag -> "true", KYUUBI_SESSION_HANDLE_KEY -> "handle2"))
  }

  test("the dialect key is not a protected key: it does not exist") {
    // the dialect follows kyuubi.engine.jdbc.type; a registered-but-dead key in the lists
    // would only confuse readers
    val result = jdbcDecision(
      normalizedConf = Map("kyuubi.engine.jdbc.dialect" -> "starrocks"),
      sessionConf = KyuubiConf(false).set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, true))
    assert(result.impersonating)
    assert(result.forbiddenKeys === Set.empty)
  }

  test("the jdbc engine type resolves in the Kyuubi precedence") {
    // advisor overlay > client > engine profile > server default
    val client = Map(ENGINE_TYPE.key -> "JDBC")
    val spark = Map(ENGINE_TYPE.key -> "SPARK_SQL")
    val profileJdbc = Some(client)
    def requested(
        overlay: Map[String, String] = Map.empty,
        clientConf: Map[String, String] = Map.empty,
        profileConf: Option[Map[String, String]] = None,
        serverDefault: String = "SPARK_SQL"): Boolean =
      decision(
        normalizedConf = clientConf,
        confOverlay = overlay,
        profileConf = profileConf,
        sessionConf = KyuubiConf(false).set(ENGINE_TYPE, serverDefault)).jdbcEngineRequested
    assert(requested(profileConf = profileJdbc))
    assert(!requested(clientConf = spark, profileConf = profileJdbc))
    assert(requested(overlay = client, clientConf = spark, profileConf = profileJdbc))
    assert(requested(clientConf = client, profileConf = Some(spark)))
    assert(requested(serverDefault = "JDBC"))
    assert(requested(clientConf = Map(ENGINE_TYPE.key -> " jdbc ")))
    assert(!requested(clientConf = Map(ENGINE_TYPE.key -> " spark_sql "), serverDefault = "JDBC"))
  }

  test("the server impersonation flags resolve in the Kyuubi precedence") {
    val profile = Some(Map(srFlag -> "true", impalaFlag -> "false"))
    // an explicit `false` of a higher source turns off an enabled server default: the
    // profile overrides the default for Impala...
    val impalaOn = KyuubiConf(false).set(ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED, true)
    assert(jdbcDecision(profileConf = profile, sessionConf = impalaOn).impersonationConf ===
      Map(srFlag -> "true"))
    // ... and the advisor overrides both the profile and the default for StarRocks
    val srOn = KyuubiConf(false).set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, true)
    assert(jdbcDecision(
      confOverlay = Map(srFlag -> "false"),
      profileConf = profile,
      sessionConf = srOn).impersonationConf === Map.empty)
    assert(jdbcDecision(sessionConf = srOn).impersonationConf === Map(srFlag -> "true"))
    // an empty default names no value either: the flag's built-in default decides, where
    // the typed getter used to throw out of the session constructor
    val emptyDefault = jdbcDecision(sessionConf = KyuubiConf(false).set(impalaFlag, " "))
    assert(emptyDefault.resolvedFlagValues === Map(srFlag -> "false", impalaFlag -> "false"))
    assert(emptyDefault.invalidFlagValues === Map.empty)
  }

  test("only the active server impersonation flags are carried into the engine session") {
    // an inactive flag is no mode statement: injecting `false` would change the overlay of
    // every plain JDBC session, and an engine without the flag runs its own mode anyway
    assert(jdbcDecision(confOverlay = Map(srFlag -> "false", impalaFlag -> "false"))
      .impersonationConf === Map.empty)
    assert(jdbcDecision().impersonationConf === Map.empty)
    assert(jdbcDecision(
      sessionConf = KyuubiConf(false).set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, true))
      .impersonationConf === Map(srFlag -> "true"))
    assert(jdbcDecision(profileConf = Some(Map(impalaFlag -> "true"))).impersonationConf ===
      Map(impalaFlag -> "true"))
  }

  test("an explicit inactive flag reaches the engine like an omitted one") {
    // the launch conf and the OpenSession overlay are built from the same optimized
    // conf. Left in the overlay, a profile's or an advisor's `false` rejected the session
    // on a reused engine running with the flag on, while the same session resolving to
    // the default inherited that engine's mode
    val client = Map("kyuubi.engine.jdbc.fetch.size" -> "100")
    def session(
        serverDefault: Boolean,
        profileFlags: Map[String, String] = Map.empty,
        advisor: Map[String, String] =
          Map.empty): (SessionConfDecision, KyuubiConf, Map[String, String]) = {
      val profile = Some(Map(ENGINE_TYPE.key -> "JDBC") ++ profileFlags)
      val conf = KyuubiConf(false).set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, serverDefault)
      val result = decision(
        normalizedConf = client,
        confOverlay = advisor,
        profileConf = profile,
        sessionConf = conf)
      val optimized = profile.get ++ client ++ advisor
      SessionConfPolicy.applyLaunchConf(conf, optimized, result)
      (result, conf, assembleEngineSessionOverlay(optimized, "handle1", result))
    }
    val (omitted, omittedLaunch, omittedOverlay) = session(serverDefault = false)
    Seq(
      "profile" -> (Map(srFlag -> "false"), Map.empty[String, String]),
      "advisor" -> (Map.empty[String, String], Map(srFlag -> "false"))).foreach {
      case (source, (profileFlags, advisor)) =>
        val (explicit, launch, overlay) = session(false, profileFlags, advisor)
        assert(explicit.impersonating === omitted.impersonating, source)
        assert(overlay === omittedOverlay, source)
        assert(
          launch.get(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED) ===
            omittedLaunch.get(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED),
          source)
    }
    // the launch conf carries the canonical boolean, not the operator's raw string
    val (_, rawLaunch, rawOverlay) = session(false, profileFlags = Map(srFlag -> " TRUE "))
    // the raw string: the typed getter would trim it and hide the difference
    assert(rawLaunch.getOption(srFlag) === Some("true"))
    assert(rawOverlay(srFlag) === "true")
    // off by the advisor over an enabled default: not a mode statement either
    val (off, offLaunch, offOverlay) =
      session(serverDefault = true, advisor = Map(srFlag -> "false"))
    assert(off.resolvedFlagValues(srFlag) === "false")
    assert(offLaunch.getOption(srFlag) === Some("false"))
    assert(!offOverlay.contains(srFlag))
    // stripped like the server-only keys, case and surrounding spaces do not matter; the
    // resolution itself looks the exact key up, so such a key is no mode statement either
    val (_, _, cased) = session(false, profileFlags = Map(s" ${srFlag.toUpperCase} " -> "true"))
    assert(!cased.keys.exists(_.trim.equalsIgnoreCase(srFlag)))
    // the other flag is canonicalized the same way
    val impalaLaunch = KyuubiConf(false)
    SessionConfPolicy.applyLaunchConf(
      impalaLaunch,
      Map(impalaFlag -> " TRUE "),
      jdbcDecision(profileConf = Some(Map(impalaFlag -> " TRUE "))))
    assert(impalaLaunch.getOption(impalaFlag) === Some("true"))
  }

  test("the decision carries the validated flag values for the engine launch configuration") {
    // the launch conf is assembled from the same optimized conf as the OpenSession overlay:
    // it must carry the value the policy resolved, not the raw operator string
    assert(jdbcDecision().resolvedFlagValues === Map(srFlag -> "false", impalaFlag -> "false"))
    assert(jdbcDecision(profileConf = Some(Map(srFlag -> " TRUE ")))
      .resolvedFlagValues === Map(srFlag -> "true", impalaFlag -> "false"))
    assert(jdbcDecision(
      confOverlay = Map(srFlag -> "false"),
      profileConf = Some(Map(srFlag -> "t")))
      .resolvedFlagValues === Map(srFlag -> "false", impalaFlag -> "false"))
    assert(jdbcDecision(
      sessionConf = KyuubiConf(false).set(ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED, true))
      .resolvedFlagValues === Map(srFlag -> "false", impalaFlag -> "true"))
  }

  test("a flag value that is not a boolean is reported, not resolved and not thrown") {
    // advisor, profile, and a server or user default: the latter used to throw out of the
    // session constructor, past the release of the session limiter slot
    val serverDefault = KyuubiConf(false).set(srFlag, "tru")
    val fromDefault = jdbcDecision(sessionConf = serverDefault)
    val fromProfile = jdbcDecision(profileConf = Some(Map(srFlag -> "yes")))
    val fromAdvisor = jdbcDecision(confOverlay = Map(srFlag -> "1"))
    Seq(
      fromDefault -> Map(srFlag -> "tru"),
      fromProfile -> Map(srFlag -> "yes"),
      fromAdvisor -> Map(srFlag -> "1")).foreach { case (result, expected) =>
      assert(result.invalidFlagValues === expected)
      assert(result.impersonationConf === Map.empty)
      // the other flag is still resolved
      assert(result.resolvedFlagValues === Map(impalaFlag -> "false"))
      assert(result.forbiddenKeys === Set.empty)
    }
    // an empty value is no mode statement, as before: the next source decides
    assert(jdbcDecision(
      confOverlay = Map(srFlag -> ""),
      sessionConf =
        KyuubiConf(false).set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, true))
      .resolvedFlagValues === Map(srFlag -> "true", impalaFlag -> "false"))
  }
}
