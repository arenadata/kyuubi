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

import org.apache.kyuubi.config.ConfigEntry
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf._
import org.apache.kyuubi.config.KyuubiReservedKeys._

private[session] object SessionConfPolicy {

  /**
   * The impersonation flags, operator-only: a client must neither turn the switch on nor
   * off. Dropped from the client conf with a warning before the advisor is consulted,
   * whatever engine the session resolves to - the flags must not depend on how the engine
   * type happens to be resolved, and no other engine reads them. The engine identity and
   * launch settings are not here: outside an impersonated JDBC engine they keep the
   * behavior of the base, and inside it they are rejected, see
   * `IMPERSONATED_JDBC_LAUNCH_KEYS`.
   */
  private val SERVER_ONLY_CONF_KEYS: Set[String] = Set(
    ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED.key,
    ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED.key)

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
    conf.partition { case (key, _) =>
      val trimmed = key.trim.toLowerCase(java.util.Locale.ROOT)
      SERVER_ONLY_CONF_KEYS.exists(_.equalsIgnoreCase(trimmed))
    }

  /**
   * What the policy resolved for one session: whether it asks for a JDBC engine, the
   * server-side impersonation flags that are on, and the client-supplied protected settings
   * the session must be refused for. Data only - the refusal itself is raised by the
   * session in `open()`.
   */
  final case class SessionConfDecision(
      jdbcEngineRequested: Boolean,
      impersonationConf: Map[String, String],
      forbiddenKeys: Set[String]) {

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

    val impersonationConf =
      if (jdbcEngineRequested) {
        activeImpersonationFlags(confOverlay, profileConf, sessionConf)
      } else {
        Map.empty[String, String]
      }

    val forbiddenKeys =
      if (impersonationConf.nonEmpty) {
        forbiddenJdbcClientKeys(normalizedConf)
      } else {
        Set.empty[String]
      }

    SessionConfDecision(jdbcEngineRequested, impersonationConf, forbiddenKeys)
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
   * Assembles the engine session overlay. An impersonating decision carries the
   * server-resolved flags that are ON (`activeImpersonationFlags`): each is re-injected
   * into the JDBC session, so a session that expects impersonation is refused by a reused
   * or prestarted engine that runs without it. With none on, the base overlay is preserved
   * and the policy injects no additional impersonation flag, so an engine that runs with a
   * flag on keeps its own, stricter, mode. The protected JDBC settings are forwarded to the
   * session only
   * when it is NOT impersonated: under impersonation the engine already holds the
   * operator's values from its launch configuration, and a second copy via OpenSession
   * would trip the engine-side guard (they may legitimately arrive here from a profile or
   * the advisor).
   */
  def assembleEngineSessionOverlay(
      optimizedConf: Map[String, String],
      sessionHandle: String,
      decision: SessionConfDecision): Map[String, String] = {
    var overlay = optimizedConf ++ Map(KYUUBI_SESSION_HANDLE_KEY -> sessionHandle)
    if (decision.impersonating) {
      overlay = (overlay ++ decision.impersonationConf) --
        impersonatedJdbcProtectedKeys(overlay.keySet)
    }
    overlay
  }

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
   * Effective server-side flag: advisor overlay > engine profile > user/server defaults.
   * A non-boolean value from the overlay or a profile falls back to the server default
   * instead of throwing: the constructor must not fail on operator data (a throw here
   * would leak the SessionLimiter slot taken before createSession).
   */
  private def resolveServerFlag(
      confOverlay: Map[String, String],
      profileConf: Option[Map[String, String]],
      entry: ConfigEntry[Boolean],
      serverDefault: Boolean): Boolean = {
    val raw = confOverlay.get(entry.key)
      .orElse(profileConf.flatMap(_.get(entry.key)))
      .map(_.trim)
      .filter(_.nonEmpty)
    raw match {
      case Some(value) => Try(value.toBoolean).getOrElse(serverDefault)
      case None => serverDefault
    }
  }

  /** The server-resolved flags that are on, as `key -> "true"`. */
  private def activeImpersonationFlags(
      confOverlay: Map[String, String],
      profileConf: Option[Map[String, String]],
      sessionConf: KyuubiConf): Map[String, String] =
    Seq(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED)
      .flatMap { entry =>
        val serverDefault = sessionConf.get(entry)
        if (resolveServerFlag(confOverlay, profileConf, entry, serverDefault)) {
          Some(entry.key -> "true")
        } else {
          None
        }
      }.toMap
}
