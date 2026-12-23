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

import scala.util.Try

import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf._
import org.apache.kyuubi.config.KyuubiReservedKeys._

private[session] object SessionConfPolicy {

  private val IMPERSONATION_FLAGS = Seq(
    ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED,
    ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED)

  /**
   * The impersonation flags, operator-only: a client must neither turn the switch on nor
   * off. Dropped from the client conf with a warning before the advisor is consulted,
   * whatever engine the session resolves to - the flags must not depend on how the engine
   * type happens to be resolved, and no other engine reads them. The engine identity and
   * launch settings are not here: outside an impersonated JDBC engine they keep the
   * behavior of the base, and inside it they are rejected, see
   * `IMPERSONATED_JDBC_LAUNCH_KEYS`.
   */
  private val SERVER_ONLY_CONF_KEYS: Set[String] = IMPERSONATION_FLAGS.map(_.key).toSet

  /**
   * JDBC-engine settings a client must not choose once the session resolves to a JDBC
   * engine with impersonation on: they select the backend connection, its credentials and
   * the session SQL - exactly what the impersonation switch is meant to protect. Rejected
   * with an error rather than dropped: a silently dropped connection URL would open the
   * session against a different backend than the client meant. Plain JDBC sessions without
   * impersonation keep the documented client-facing behavior. `kyuubi.engine.jdbc.dialect`
   * is deliberately absent: it is not a registered setting (the dialect follows
   * `kyuubi.engine.jdbc.type`).
   */
  private val IMPERSONATED_JDBC_SESSION_KEYS: Set[String] = Set(
    "kyuubi.engine.jdbc.driver.class",
    "kyuubi.engine.jdbc.type",
    "kyuubi.engine.jdbc.initialize.sql",
    "kyuubi.engine.jdbc.session.initialize.sql")

  private val IMPERSONATED_JDBC_SESSION_PREFIXES: Set[String] = Set(
    "kyuubi.engine.jdbc.connection.")

  /**
   * The process-launching counterpart, same policy: a client shaping the engine JVM (an
   * agent, the classpath, memory, the deploy mode, the engine main resource, the engine
   * environment, its Kerberos identity or the authentication of its port) would run code,
   * or pick the identity, inside the very process that performs the impersonated switches.
   */
  private val IMPERSONATED_JDBC_LAUNCH_KEYS: Set[String] = Set(
    "kyuubi.engine.principal",
    "kyuubi.engine.keytab",
    "kyuubi.engine.security.enabled",
    "kyuubi.engine.jdbc.java.options",
    "kyuubi.engine.jdbc.extra.classpath",
    "kyuubi.engine.jdbc.memory",
    "kyuubi.engine.jdbc.deploy.mode",
    "kyuubi.session.engine.jdbc.main.resource")

  private val IMPERSONATED_JDBC_LAUNCH_PREFIXES: Set[String] = Set(
    "kyuubi.engineenv.")

  /** (server-only settings, the rest) of a client session configuration. */
  def partitionServerOnly(
      conf: Map[String, String]): (Map[String, String], Map[String, String]) =
    conf.partition { case (key, _) => isImpersonationFlag(key) }

  /**
   * What the policy resolved for one session: whether it asks for a JDBC engine, the
   * client-supplied protected settings it must be refused for, and the impersonation
   * flags as the policy validated them (`resolvedFlagValues`, canonical booleans) or
   * failed to (`invalidFlagValues`, key to the operator's raw value). Both maps are
   * empty for any other engine. Data only - the refusals are raised in `open()`.
   */
  final case class SessionConfDecision(
      jdbcEngineRequested: Boolean,
      forbiddenKeys: Set[String],
      resolvedFlagValues: Map[String, String],
      invalidFlagValues: Map[String, String]) {

    /** The flags that are on, as `key -> "true"`. */
    val impersonationConf: Map[String, String] = resolvedFlagValues.filter(_._2 == "true")

    def impersonating: Boolean = jdbcEngineRequested && impersonationConf.nonEmpty

    val flagNames: Seq[String] = impersonationConf.keys.toSeq.sorted
  }

  /**
   * Resolves the policy. The engine type follows the Kyuubi precedence (advisor overlay >
   * client > engine profile > server default); the operator's impersonation flags are
   * looked up without the client (advisor overlay > engine profile > user/server defaults):
   * a client's value was already dropped from the client conf. `normalizedConf` holds the
   * client settings after normalization and before that server-only filtering - the
   * protected settings are looked up in it, not in `clientConf`. Must be taken before the
   * session defaults are overwritten with the optimized conf: it reads `sessionConf`, and
   * the result must not depend on the moment it is first used.
   */
  def decide(
      normalizedConf: Map[String, String],
      clientConf: Map[String, String],
      confOverlay: Map[String, String],
      profileConf: Option[Map[String, String]],
      sessionConf: KyuubiConf): SessionConfDecision = {
    val jdbcEngineRequested =
      resolveJdbcEngine(confOverlay, clientConf, profileConf, sessionConf.get(ENGINE_TYPE))

    // for any other engine the flags are not read at all
    val (resolvedFlagValues, invalidFlagValues) =
      if (jdbcEngineRequested) {
        resolveImpersonationFlags(confOverlay, profileConf, sessionConf)
      } else {
        (Map.empty[String, String], Map.empty[String, String])
      }
    val resolved =
      SessionConfDecision(jdbcEngineRequested, Set.empty, resolvedFlagValues, invalidFlagValues)
    resolved.copy(forbiddenKeys =
      if (resolved.impersonating) forbiddenJdbcClientKeys(normalizedConf) else Set.empty)
  }

  /**
   * Applies the optimized conf to the session conf, the base of the engine launch
   * configuration: the forbidden client settings are left out, and the impersonation
   * flags carry the policy's canonical booleans instead of the operator's raw strings.
   */
  def applyLaunchConf(
      sessionConf: KyuubiConf,
      optimizedConf: Map[String, String],
      decision: SessionConfDecision): Unit = {
    optimizedConf.foreach {
      case (USE_CATALOG, _) =>
      case (USE_DATABASE, _) =>
      case (key, _)
          if decision.forbiddenKeys.contains(key.trim.toLowerCase(java.util.Locale.ROOT)) =>
      case (key, value) => sessionConf.set(key, value)
    }
    decision.resolvedFlagValues.foreach { case (key, value) => sessionConf.set(key, value) }
  }

  private def matchesImpersonatedJdbcFamily(key: String): Boolean = {
    val trimmed = key.trim.toLowerCase(java.util.Locale.ROOT)
    IMPERSONATED_JDBC_SESSION_KEYS.contains(trimmed) ||
    IMPERSONATED_JDBC_SESSION_PREFIXES.exists(trimmed.startsWith) ||
    IMPERSONATED_JDBC_LAUNCH_KEYS.contains(trimmed) ||
    IMPERSONATED_JDBC_LAUNCH_PREFIXES.exists(trimmed.startsWith)
  }

  /** The client-supplied keys the impersonation guard rejects, normalized for messages. */
  private def forbiddenJdbcClientKeys(conf: Map[String, String]): Set[String] =
    conf.keys.filter(matchesImpersonatedJdbcFamily)
      .map(_.trim.toLowerCase(java.util.Locale.ROOT)).toSet

  private def impersonatedJdbcProtectedKeys(keys: Iterable[String]): Set[String] =
    keys.filter(matchesImpersonatedJdbcFamily).toSet

  /**
   * Assembles the engine session overlay. For a JDBC session the impersonation flags of
   * the base overlay (the raw strings of the profile and the advisor) are replaced by
   * what the policy resolved: a flag that is on is re-injected, so a session that expects
   * impersonation is refused by a reused or prestarted engine that runs without it; a
   * flag that is off, explicit or by default, is absent and the session inherits the
   * mode of a reused engine. The protected JDBC settings are forwarded only when it is
   * NOT impersonated: under impersonation the engine already holds the operator's
   * values, and a second copy via OpenSession would trip the engine-side guard.
   */
  def assembleEngineSessionOverlay(
      optimizedConf: Map[String, String],
      sessionHandle: String,
      decision: SessionConfDecision): Map[String, String] = {
    var overlay = optimizedConf ++ Map(KYUUBI_SESSION_HANDLE_KEY -> sessionHandle)
    if (decision.jdbcEngineRequested) {
      overlay --= overlay.keys.filter(isImpersonationFlag)
      if (decision.impersonating) {
        overlay = (overlay ++ decision.impersonationConf) --
          impersonatedJdbcProtectedKeys(overlay.keySet)
      }
    }
    overlay
  }

  private def isImpersonationFlag(key: String): Boolean =
    SERVER_ONLY_CONF_KEYS.contains(key.trim.toLowerCase(java.util.Locale.ROOT))

  /** Effective engine type: advisor overlay > client > engine profile > server default. */
  private def resolveJdbcEngine(
      confOverlay: Map[String, String],
      clientConf: Map[String, String],
      profileConf: Option[Map[String, String]],
      serverDefault: String): Boolean =
    confOverlay.get(ENGINE_TYPE.key)
      .orElse(clientConf.get(ENGINE_TYPE.key))
      .orElse(profileConf.flatMap(_.get(ENGINE_TYPE.key)))
      .getOrElse(serverDefault)
      .trim.equalsIgnoreCase("JDBC")

  /**
   * The impersonation flags as a JDBC session resolves them: (the canonical
   * `key -> "true"/"false"` of every flag that has a boolean value, the operator's raw
   * value of every flag that has not). Advisor overlay > engine profile > user/server
   * default; an absent or empty value of a source hands over to the next one. A value
   * that is not a boolean is reported instead of thrown - a throw in the constructor
   * would leak the SessionLimiter slot, which is also why the default is read as a raw
   * string: the typed getter parses it.
   */
  private def resolveImpersonationFlags(
      confOverlay: Map[String, String],
      profileConf: Option[Map[String, String]],
      sessionConf: KyuubiConf): (Map[String, String], Map[String, String]) = {
    val (valid, invalid) = IMPERSONATION_FLAGS.flatMap { entry =>
      val raw = Seq(
        confOverlay.get(entry.key),
        profileConf.flatMap(_.get(entry.key)),
        sessionConf.getOption(entry.key))
        .flatMap(_.map(_.trim).filter(_.nonEmpty))
        .headOption
        .orElse(entry.defaultVal.map(_.toString))
      raw.map(entry -> _)
    }.partition { case (_, value) => Try(value.toBoolean).isSuccess }
    (
      valid.map { case (entry, value) => entry.key -> value.toBoolean.toString }.toMap,
      invalid.map { case (entry, value) => entry.key -> value }.toMap)
  }
}
