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

import java.sql.{Connection, DatabaseMetaData}

import scala.util.{Failure, Success, Try}

import org.apache.kyuubi.KyuubiSQLException
import org.apache.kyuubi.config.ConfigEntry
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf._
import org.apache.kyuubi.config.KyuubiReservedKeys.{KYUUBI_SESSION_HANDLE_KEY, KYUUBI_SESSION_USER_KEY}
import org.apache.kyuubi.engine.jdbc.connection.ConnectionProvider
import org.apache.kyuubi.engine.jdbc.starrocks.StarRocksConnectionProvider
import org.apache.kyuubi.engine.jdbc.util.KyuubiJdbcUtils
import org.apache.kyuubi.session.{AbstractSession, SessionHandle, SessionManager}
import org.apache.kyuubi.shaded.hive.service.rpc.thrift.{TGetInfoType, TGetInfoValue, TProtocolVersion}

class JdbcSessionImpl(
    protocol: TProtocolVersion,
    user: String,
    password: String,
    ipAddress: String,
    conf: Map[String, String],
    sessionManager: SessionManager)
  extends AbstractSession(protocol, user, password, ipAddress, conf, sessionManager) {

  override val handle: SessionHandle =
    conf.get(KYUUBI_SESSION_HANDLE_KEY).map(SessionHandle.fromUUID).getOrElse(SessionHandle())

  private[jdbc] var sessionConnection: Connection = _

  private var databaseMetaData: DatabaseMetaData = _

  val sessionConf: KyuubiConf = normalizeConf

  private def normalizeConf: KyuubiConf = {
    val kyuubiConf = sessionManager.getConf.clone
    // the impersonation mode is a property of the engine instance: the server injects the
    // flag it runs with into the session, so a mismatch here means the session expects
    // impersonation while this engine runs without it. The opposite direction needs no
    // check: a session without the flag leaves this engine's own value in place, so a
    // prestarted impersonating engine is never downgraded to the service account
    val mismatches = JdbcSessionImpl.impersonationModeMismatches(conf, kyuubiConf)
    if (mismatches.nonEmpty) {
      throw KyuubiSQLException(
        "The session impersonation mode differs from the engine configuration: " +
          mismatches.mkString("; "))
    }
    val activeFlag =
      if (kyuubiConf.get(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED)) {
        Some(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED)
      } else if (kyuubiConf.get(ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED)) {
        Some(ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED)
      } else {
        None
      }
    activeFlag.foreach { flag =>
      // defense-in-depth for clients that reach the engine directly (prestarted engines,
      // engine-port access): the server filters these from its sessions already, and the
      // operator's own connection settings live in the engine launch configuration, not in
      // the per-session overlay
      val forbidden = JdbcSessionImpl.protectedSessionConfKeys(conf)
      if (forbidden.nonEmpty) {
        throw KyuubiSQLException(
          s"Session conf keys ${forbidden.mkString("[", ", ", "]")} are managed by the " +
            s"server while ${flag.key} is enabled")
      }
      if (flag == ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED) {
        // the StarRocks-specific identity invariant: connecting with the session user's own
        // password is an alternative identity mechanism and cannot be mixed with the switch
        StarRocksConnectionProvider.checkNoPropagateCredential(kyuubiConf)
      }
    }
    if (kyuubiConf.get(ENGINE_JDBC_CONNECTION_PROPAGATECREDENTIAL)) {
      kyuubiConf.set(ENGINE_JDBC_CONNECTION_USER, user)
      kyuubiConf.set(ENGINE_JDBC_CONNECTION_PASSWORD, password)
    }
    conf.foreach { case (k, v) => kyuubiConf.set(k, v) }
    // the user of this session (not necessarily the engine owner); used e.g. for Impala
    // delegation by ImpalaConnectionProvider
    kyuubiConf.set(KYUUBI_SESSION_USER_KEY, user)
    kyuubiConf
  }

  override def open(): Unit = {
    info(s"Starting to open jdbc session.")
    if (sessionConnection == null) {
      sessionConnection = ConnectionProvider.create(sessionConf)
      databaseMetaData = sessionConnection.getMetaData
    }
    KyuubiJdbcUtils.initializeJdbcSession(
      sessionConf,
      sessionConnection,
      sessionConf.get(ENGINE_JDBC_SESSION_INITIALIZE_SQL))
    super.open()
    info(s"The jdbc session is started.")
  }

  override def getInfo(infoType: TGetInfoType): TGetInfoValue = withAcquireRelease() {
    assert(databaseMetaData != null, "JDBC session has not been initialized")
    infoType match {
      case TGetInfoType.CLI_SERVER_NAME | TGetInfoType.CLI_DBMS_NAME =>
        TGetInfoValue.stringValue(databaseMetaData.getDatabaseProductName)
      case TGetInfoType.CLI_DBMS_VER =>
        TGetInfoValue.stringValue(databaseMetaData.getDatabaseProductVersion)
      case TGetInfoType.CLI_ODBC_KEYWORDS => TGetInfoValue.stringValue("Unimplemented")
      case TGetInfoType.CLI_MAX_COLUMN_NAME_LEN =>
        TGetInfoValue.lenValue(databaseMetaData.getMaxColumnNameLength)
      case TGetInfoType.CLI_MAX_SCHEMA_NAME_LEN =>
        TGetInfoValue.lenValue(databaseMetaData.getMaxSchemaNameLength)
      case TGetInfoType.CLI_MAX_TABLE_NAME_LEN =>
        TGetInfoValue.lenValue(databaseMetaData.getMaxTableNameLength)
      case _ => throw KyuubiSQLException(s"Unrecognized GetInfoType value: $infoType")
    }
  }

  override def close(): Unit = {
    Try {
      if (sessionConnection != null) {
        sessionConnection.close()
      }
    } match {
      case Success(_) =>
        info(s"Closed session connection.")
      case Failure(exception) =>
        warn("Failed to close session connection, ignored it.", exception)
    }
    super.close()
  }

}

object JdbcSessionImpl {

  private[session] val impersonationFlags: Seq[ConfigEntry[Boolean]] = Seq(
    ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED,
    ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED)

  /**
   * The connection and session SQL settings a session must not carry while impersonation is
   * on: the operator's own connection settings live in the engine launch configuration, so
   * anything of this family in the session overlay is either a direct client's attempt to
   * pick the account or a misrouted server overlay. The impersonation flags themselves are
   * not here - they are checked as a mode mismatch instead. The launch-only settings are
   * enforced on the server side, where the process is actually assembled.
   */
  private val PROTECTED_SESSION_KEYS: Set[String] = Set(
    "kyuubi.engine.jdbc.driver.class",
    "kyuubi.engine.jdbc.type",
    "kyuubi.engine.jdbc.initialize.sql",
    "kyuubi.engine.jdbc.session.initialize.sql")

  private val PROTECTED_SESSION_PREFIXES: Set[String] = Set(
    "kyuubi.engine.jdbc.connection.")

  private[session] def protectedSessionConfKeys(conf: Map[String, String]): Seq[String] =
    conf.keys.filter { key =>
      val trimmed = key.trim.toLowerCase(java.util.Locale.ROOT)
      PROTECTED_SESSION_KEYS.contains(trimmed) ||
      PROTECTED_SESSION_PREFIXES.exists(trimmed.startsWith)
    }.map(_.trim.toLowerCase(java.util.Locale.ROOT)).toSeq.sorted

  /**
   * A session may not ask for an impersonation mode the engine does not run: the flag value
   * a session carries must agree with the engine configuration in both directions. A value
   * that is not a boolean (or is empty) is not a valid mode statement either - treating it
   * as no-op would let the overlay below overwrite the engine's valid flag with garbage, so
   * it fails closed.
   */
  private[session] def impersonationModeMismatches(
      sessionConf: Map[String, String],
      engineConf: KyuubiConf): Seq[String] =
    impersonationFlags.flatMap { entry =>
      sessionConf.get(entry.key).map(_.trim).flatMap { value =>
        Try(value.toBoolean).toOption match {
          case Some(actual) if actual == engineConf.get(entry) => None
          case Some(actual) =>
            Some(s"requires ${entry.key}=$actual, but the engine runs with " +
              s"${entry.key}=${engineConf.get(entry)}")
          case None =>
            Some(s"requires ${entry.key} to be a boolean, got '$value'")
        }
      }
    }
}
