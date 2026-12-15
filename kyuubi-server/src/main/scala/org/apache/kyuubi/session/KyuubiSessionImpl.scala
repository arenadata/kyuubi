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

import java.util.Base64

import scala.collection.JavaConverters._
import scala.util.Try

import org.apache.kyuubi.KyuubiSQLException
import org.apache.kyuubi.client.KyuubiSyncThriftClient
import org.apache.kyuubi.config.ConfigEntry
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf._
import org.apache.kyuubi.config.KyuubiConf.EngineOpenOnFailure._
import org.apache.kyuubi.config.KyuubiReservedKeys._
import org.apache.kyuubi.engine.{EngineProfile, EngineProfileResolver, EngineRef, KyuubiApplicationManager}
import org.apache.kyuubi.events.{EventBus, KyuubiSessionEvent}
import org.apache.kyuubi.ha.HighAvailabilityConf.HA_ENGINE_REF_ID
import org.apache.kyuubi.ha.client.DiscoveryClientProvider._
import org.apache.kyuubi.ha.client.ServiceNodeInfo
import org.apache.kyuubi.operation.{Operation, OperationHandle}
import org.apache.kyuubi.operation.log.OperationLog
import org.apache.kyuubi.service.authentication.InternalSecurityAccessor
import org.apache.kyuubi.session.SessionType.SessionType
import org.apache.kyuubi.shaded.hive.service.rpc.thrift._
import org.apache.kyuubi.shaded.thrift.transport.TTransportException
import org.apache.kyuubi.sql.parser.server.KyuubiParser
import org.apache.kyuubi.sql.plan.command.RunnableCommand
import org.apache.kyuubi.util.SignUtils

class KyuubiSessionImpl(
    protocol: TProtocolVersion,
    user: String,
    password: String,
    ipAddress: String,
    conf: Map[String, String],
    sessionManager: KyuubiSessionManager,
    val sessionConf: KyuubiConf,
    doAsEnabled: Boolean,
    parser: KyuubiParser)
  extends KyuubiSession(protocol, user, password, ipAddress, conf, sessionManager) {

  override val sessionType: SessionType = SessionType.INTERACTIVE

  // The engine profile resolved for this session, if any. When None, behavior is unchanged.
  private[kyuubi] val engineProfile: Option[EngineProfile] =
    EngineProfileResolver.resolve(
      sessionManager.getConf,
      sessionManager.engineProfileRegistry,
      user,
      sessionManager.groupProvider.groups(user, normalizedConf.asJava).toSeq,
      normalizedConf)

  /**
   * The client's session settings without the unconditionally server-only keys (see
   * [[KyuubiSessionImpl.SERVER_ONLY_CONF_KEYS]]): those come only from the server
   * configuration (defaults, user defaults, engine profiles).
   */
  private val clientConf: Map[String, String] = {
    val (dropped, kept) = KyuubiSessionImpl.partitionServerOnly(normalizedConf)
    if (dropped.nonEmpty) {
      warn(s"Ignoring server-only session settings sent by $user: ${dropped.keys.mkString(", ")}")
    }
    kept
  }

  // the advisor is consulted once and sees the client conf without the server-only keys:
  // an echoing plugin then cannot hand a dropped key back, and a refreshed plugin cache
  // cannot produce a different overlay within one session; a null advisor result keeps the
  // upstream behavior of falling back to the client conf
  private[kyuubi] val confOverlay: Option[Map[String, String]] =
    Option(sessionManager.sessionConfAdvisor.map(_.getConfOverlay(
      user,
      clientConf.asJava).asScala).reduce(_ ++ _)).map(_.toMap)

  private[kyuubi] val optimizedConf: Map[String, String] = {
    val mergedConf = confOverlay match {
      case Some(overlay) => clientConf ++ overlay
      case None =>
        warn(s"the server plugin return null value for user: $user, ignore it")
        clientConf
    }
    engineProfile match {
      case Some(profile) =>
        // A profile supplies engine type, env, Kyuubi session vars and engine-native config as
        // defaults; any option the client sent (e.g. via the JDBC url) overrides the profile.
        // The resolved profile name is recorded so it can be surfaced as a service discovery
        // attribute for the Web UI.
        profile.conf ++ mergedConf + (KYUUBI_ENGINE_PROFILE_NAME_KEY -> profile.name)
      case None => mergedConf
    }
  }

  // Resolved once in the exact Kyuubi precedence (advisor overlay > client > engine profile
  // > user/server defaults): the JDBC client settings are only guarded when the session
  // actually resolves to a JDBC engine with impersonation on. Matched against the raw
  // client conf - validateAndNormalizeConf has already stripped the `set:hiveconf:` prefixes,
  // so they cannot bypass it. Values are looked up without the typed `get`: an invalid
  // client value must surface as this guard's error, not as a constructor failure, which
  // would leak the SessionLimiter slot taken before createSession.
  private[kyuubi] val jdbcEngineRequested: Boolean =
    KyuubiSessionImpl.resolveJdbcEngine(
      confOverlay.getOrElse(Map.empty),
      clientConf,
      engineProfile.map(_.conf),
      sessionConf.get(ENGINE_TYPE))

  // the server-resolved impersonation flag values, computed once in the Kyuubi precedence;
  // re-injected into the engine session overlay so a reused or prestarted engine cannot run
  // in a different impersonation mode than this session expects
  private[kyuubi] val jdbcImpersonationConf: Map[String, String] =
    if (jdbcEngineRequested) {
      Seq(
        ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED,
        ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED).map { entry =>
        entry.key -> KyuubiSessionImpl
          .resolveServerFlag(
            confOverlay.getOrElse(Map.empty),
            engineProfile.map(_.conf),
            entry,
            sessionConf.get(entry))
          .toString
      }.toMap
    } else {
      Map.empty
    }

  private[kyuubi] val jdbcImpersonationFlags: Seq[String] =
    jdbcImpersonationConf.filter(_._2 == "true").keys.toSeq.sorted

  private[kyuubi] val forbiddenClientKeys: Set[String] =
    if (jdbcImpersonationFlags.nonEmpty) {
      KyuubiSessionImpl.forbiddenJdbcClientKeys(normalizedConf)
    } else {
      Set.empty
    }

  optimizedConf.foreach {
    case (USE_CATALOG, _) =>
    case (USE_DATABASE, _) =>
    case (key, _)
        if forbiddenClientKeys.contains(
          key.trim.toLowerCase(java.util.Locale.ROOT)) =>
    case (key, value) => sessionConf.set(key, value)
  }

  private lazy val engineCredentials = renewEngineCredentials()

  lazy val engine: EngineRef = new EngineRef(
    sessionConf,
    user,
    doAsEnabled,
    sessionManager.groupProvider,
    sessionConf.get(HA_ENGINE_REF_ID).getOrElse(handle.identifier.toString),
    sessionManager.applicationManager,
    sessionManager.engineStartupProcessSemaphore)
  private[kyuubi] val launchEngineOp = sessionManager.operationManager
    .newLaunchEngineOperation(this, sessionConf.get(SESSION_ENGINE_LAUNCH_ASYNC))

  private lazy val sessionUserSignBase64: String =
    SignUtils.signWithPrivateKey(user, sessionManager.signingPrivateKey)

  private val sessionEvent = KyuubiSessionEvent(this)
  EventBus.post(sessionEvent)

  override def getSessionEvent: Option[KyuubiSessionEvent] = {
    Option(sessionEvent)
  }

  override def checkSessionAccessPathURIs(): Unit = {
    KyuubiApplicationManager.checkApplicationAccessPaths(
      sessionConf.get(ENGINE_TYPE),
      sessionConf.getAll,
      sessionManager.getConf)
  }

  @volatile private var _client: KyuubiSyncThriftClient = _
  def client: KyuubiSyncThriftClient = _client
  def engineConnectUrl: Option[String] = Option(_client).flatMap(_.engineConnectUrl)

  @volatile private var _engineSessionHandle: SessionHandle = _

  @volatile private var openSessionError: Option[Throwable] = None

  override def open(): Unit = handleSessionException {
    traceMetricsOnOpen()

    if (forbiddenClientKeys.nonEmpty) {
      // raised here rather than in the constructor: a constructor throw would leak the
      // SessionLimiter slot taken in openSession, and the metrics close would fire without
      // its open; raised before anything touches the engine, async launch included
      throw KyuubiSQLException(
        s"Client session settings ${forbiddenClientKeys.toSeq.sorted.mkString("[", ", ", "]")} " +
          "are managed by the server while JDBC impersonation is enabled " +
          s"(${jdbcImpersonationFlags.mkString(", ")})")
    }

    checkSessionAccessPathURIs()

    // we should call super.open before running launch engine operation
    super.open()

    sessionManager.tempFileService.addPathToExpiration(operationalLogRootDir.get)

    runOperation(launchEngineOp)
  }

  def getEngineNode: Option[ServiceNodeInfo] = {
    withDiscoveryClient(sessionConf) { discoveryClient =>
      engine.getServiceNode(discoveryClient, _client.hostPort)
    }
  }

  private[kyuubi] def openEngineSession(extraEngineLog: Option[OperationLog] = None): Unit =
    handleSessionException {
      withDiscoveryClient(sessionConf) { discoveryClient =>
        // FRONTEND_PROTOCOLS is server-only and stripped by getUserDefaults().
        // Re-inject the server value so the engine subprocess starts the correct services
        // (e.g., SPARK_CONNECT causes the engine to start its Spark Connect server).
        sessionConf.set(
          FRONTEND_PROTOCOLS.key,
          sessionManager.getConf.get(FRONTEND_PROTOCOLS).mkString(","))

        var openEngineSessionConf = KyuubiSessionImpl.assembleEngineSessionOverlay(
          optimizedConf,
          handle.identifier.toString,
          jdbcEngineRequested,
          jdbcImpersonationConf)
        if (engineCredentials.nonEmpty) {
          sessionConf.set(KYUUBI_ENGINE_CREDENTIALS_KEY, engineCredentials)
          openEngineSessionConf =
            openEngineSessionConf ++ Map(KYUUBI_ENGINE_CREDENTIALS_KEY -> engineCredentials)
        }

        if (sessionConf.get(SESSION_USER_SIGN_ENABLED)) {
          openEngineSessionConf = openEngineSessionConf +
            (SESSION_USER_SIGN_ENABLED.key ->
              sessionConf.get(SESSION_USER_SIGN_ENABLED).toString) +
            (KYUUBI_SESSION_SIGN_PUBLICKEY ->
              Base64.getEncoder.encodeToString(
                sessionManager.signingPublicKey.getEncoded)) +
            (KYUUBI_SESSION_USER_SIGN -> sessionUserSignBase64)
        }

        val maxAttempts = sessionManager.getConf.get(ENGINE_OPEN_MAX_ATTEMPTS)
        val retryWait = sessionManager.getConf.get(ENGINE_OPEN_RETRY_WAIT)
        val openOnFailure =
          EngineOpenOnFailure.withName(sessionManager.getConf.get(ENGINE_OPEN_ON_FAILURE))
        var attempt = 0
        var shouldRetry = true
        while (attempt <= maxAttempts && shouldRetry) {
          val (host, port) = engine.getOrCreate(discoveryClient, extraEngineLog)

          def deregisterEngine(): Unit =
            try {
              engine.deregister(discoveryClient, (host, port))
            } catch {
              case e: Throwable =>
                warn(s"Error on de-registering engine [${engine.engineSpace} $host:$port]", e)
            }

          var engineClient: KyuubiSyncThriftClient = null
          try {
            val passwd =
              if (sessionManager.getConf.get(ENGINE_SECURITY_ENABLED)) {
                InternalSecurityAccessor.get().issueToken()
              } else {
                Option(password).filter(_.nonEmpty).getOrElse("anonymous")
              }
            engineClient =
              KyuubiSyncThriftClient.createClient(user, passwd, host, port, sessionConf)
            _engineSessionHandle =
              engineClient.openSession(protocol, user, passwd, openEngineSessionConf)
            _client = engineClient
            if (isClosed) {
              shouldRetry = false
              throw KyuubiSQLException(s"KyuubiSession $handle has been closed")
            }
            logSessionInfo(s"Connected to engine [$host:$port]/[${client.engineId.getOrElse("")}]" +
              s" with ${_engineSessionHandle}]")
            shouldRetry = false
          } catch {
            case e: TTransportException
                if attempt < maxAttempts && e.getCause.isInstanceOf[java.net.ConnectException] &&
                  e.getCause.getMessage.contains("Connection refused") =>
              warn(
                s"Failed to open [${engine.defaultEngineName} $host:$port] after" +
                  s" $attempt/$maxAttempts times, retrying",
                e.getCause)
              Thread.sleep(retryWait)
              openOnFailure match {
                case DEREGISTER_IMMEDIATELY => deregisterEngine()
                case _ =>
              }
              shouldRetry = true
            case e: Throwable =>
              error(
                s"Opening engine [${engine.defaultEngineName} $host:$port]" +
                  s" for $user session failed",
                e)
              openSessionError = Some(e)
              openOnFailure match {
                case DEREGISTER_IMMEDIATELY | DEREGISTER_AFTER_RETRY => deregisterEngine()
                case _ =>
              }
              throw e
          } finally {
            attempt += 1
            if ((isClosed || shouldRetry) && engineClient != null) {
              try {
                engineClient.closeSession()
              } catch {
                case e: Throwable =>
                  warn(
                    "Error on closing broken client of engine " +
                      s"[${engine.defaultEngineName} $host:$port]",
                    e)
              }
            }
          }
        }
        sessionEvent.openedTime = System.currentTimeMillis()
        sessionEvent.remoteSessionId = _engineSessionHandle.identifier.toString
        _client.engineId.foreach(e => sessionEvent.engineId = e)
        _client.engineName.foreach(e => sessionEvent.engineName = e)
        _client.engineUrl.foreach(e => sessionEvent.engineUrl = e)
        EventBus.post(sessionEvent)
      }
    }

  override protected def runOperation(operation: Operation): OperationHandle = {
    if (operation != launchEngineOp) {
      try {
        waitForEngineLaunched()
      } catch {
        case t: Throwable =>
          sessionManager.operationManager.closeOperation(operation.getHandle)
          throw t
      }
      sessionEvent.totalOperations += 1
    }
    super.runOperation(operation)
  }

  @volatile private var engineLaunched: Boolean = false

  private[kyuubi] def waitForEngineLaunched(): Unit = {
    if (!engineLaunched) {
      Option(launchEngineOp).foreach { op =>
        val waitingStartTime = System.currentTimeMillis()
        logSessionInfo(s"Starting to wait the launch engine operation finished")

        op.getBackgroundHandle.get()

        val elapsedTime = System.currentTimeMillis() - waitingStartTime
        logSessionInfo(s"Engine has been launched, elapsed time: ${elapsedTime / 1000} s")

        if (_engineSessionHandle == null) {
          val ex = op.getStatus.exception.getOrElse(
            KyuubiSQLException(s"Failed to launch engine for $handle"))
          throw ex
        }

        engineLaunched = true
      }
    }
  }

  private def renewEngineCredentials(): String = {
    try {
      sessionManager.credentialsManager.renewCredentials(engine.appUser)
    } catch {
      case e: Exception =>
        error(s"Failed to renew engine credentials for $handle", e)
        ""
    }
  }

  override def close(): Unit = {
    super.close()
    sessionManager.credentialsManager.removeSessionCredentialsEpoch(handle.identifier.toString)
    try {
      if (_client != null) _client.closeSession()
    } finally {
      openSessionError.foreach { _ => if (engine != null) engine.close() }
      sessionEvent.endTime = System.currentTimeMillis()
      EventBus.post(sessionEvent)
      traceMetricsOnClose()
    }
  }

  override def getInfo(infoType: TGetInfoType): TGetInfoValue = {
    sessionConf.get(SERVER_INFO_PROVIDER) match {
      case "SERVER" => super.getInfo(infoType)
      case "ENGINE" => withAcquireRelease() {
          waitForEngineLaunched()
          client.getInfo(infoType).getInfoValue
        }
      case unknown => throw new IllegalArgumentException(s"Unknown server info provider $unknown")
    }
  }

  override def executeStatement(
      statement: String,
      confOverlay: Map[String, String],
      runAsync: Boolean,
      queryTimeout: Long): OperationHandle = withAcquireRelease() {
    val kyuubiNode = parser.parsePlan(statement)
    kyuubiNode match {
      case command: RunnableCommand =>
        val operation = sessionManager.operationManager.newExecuteOnServerOperation(
          this,
          runAsync,
          command)
        runOperation(operation)
      case _ => super.executeStatement(statement, confOverlay, runAsync, queryTimeout)
    }
  }

  def checkEngineConnectionAlive(): Boolean = {
    if (client == null) return true // client has not been initialized
    if (client.engineConnectionClosed) return false
    !client.remoteEngineBroken
  }
}

object KyuubiSessionImpl {

  /**
   * Settings only the server may choose for ANY engine: they shape the child-process
   * engine's own identity and frontend authentication (a client choosing them would inject
   * an identity or open the engine port), or turn impersonation on and off. Dropped from
   * the client conf with a warning, whatever engine the session resolves to and whatever
   * the impersonation state is - the flags must not depend on how the engine type happens
   * to be resolved.
   */
  val SERVER_ONLY_CONF_KEYS: Set[String] = Set(
    "kyuubi.engine.principal",
    "kyuubi.engine.keytab",
    "kyuubi.engine.security.enabled",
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
  val IMPERSONATED_JDBC_SESSION_KEYS: Set[String] = Set(
    "kyuubi.engine.jdbc.driver.class",
    "kyuubi.engine.jdbc.type",
    "kyuubi.engine.jdbc.initialize.sql",
    "kyuubi.engine.jdbc.session.initialize.sql")

  val IMPERSONATED_JDBC_SESSION_PREFIXES: Set[String] = Set(
    "kyuubi.engine.jdbc.connection.")

  /**
   * The process-launching counterpart, same policy: a client shaping the engine JVM (an
   * agent, the classpath, memory, the deploy mode, the engine main resource, the engine
   * environment) would run code inside the very process that performs the impersonated
   * switches.
   */
  val IMPERSONATED_JDBC_LAUNCH_KEYS: Set[String] = Set(
    "kyuubi.engine.jdbc.java.options",
    "kyuubi.engine.jdbc.extra.classpath",
    "kyuubi.engine.jdbc.memory",
    "kyuubi.engine.jdbc.deploy.mode",
    "kyuubi.session.engine.jdbc.main.resource")

  val IMPERSONATED_JDBC_LAUNCH_PREFIXES: Set[String] = Set(
    "kyuubi.engineenv.")

  /** (server-only settings, the rest) of a client session configuration. */
  private[session] def partitionServerOnly(
      conf: Map[String, String]): (Map[String, String], Map[String, String]) =
    conf.partition { case (key, _) =>
      val trimmed = key.trim.toLowerCase(java.util.Locale.ROOT)
      SERVER_ONLY_CONF_KEYS.exists(_.equalsIgnoreCase(trimmed))
    }

  private[session] def matchesImpersonatedJdbcFamily(key: String): Boolean = {
    val trimmed = key.trim.toLowerCase(java.util.Locale.ROOT)
    IMPERSONATED_JDBC_SESSION_KEYS.contains(trimmed) ||
    IMPERSONATED_JDBC_SESSION_PREFIXES.exists(trimmed.startsWith) ||
    IMPERSONATED_JDBC_LAUNCH_KEYS.contains(trimmed) ||
    IMPERSONATED_JDBC_LAUNCH_PREFIXES.exists(trimmed.startsWith)
  }

  /** The client-supplied keys the impersonation guard rejects, normalized for messages. */
  private[session] def forbiddenJdbcClientKeys(conf: Map[String, String]): Set[String] =
    conf.keys.filter(matchesImpersonatedJdbcFamily)
      .map(_.trim.toLowerCase(java.util.Locale.ROOT)).toSet

  private[session] def impersonatedJdbcProtectedKeys(keys: Iterable[String]): Set[String] =
    keys.filter(matchesImpersonatedJdbcFamily).toSet

  /**
   * Assembles the engine session overlay. Impersonation flags are server-only: their
   * server-resolved values are always re-injected into JDBC sessions, so a reused or
   * prestarted engine cannot run in a different impersonation mode than the session
   * expects (the engine fails on a mismatch in either direction). The protected JDBC
   * settings, on the other hand, are forwarded to the session only when the session is
   * NOT impersonated: under impersonation the engine already holds the operator's values
   * from its launch configuration, and a second copy via OpenSession would trip the
   * engine-side guard (they may legitimately arrive here from a profile or the advisor).
   */
  private[session] def assembleEngineSessionOverlay(
      optimizedConf: Map[String, String],
      sessionHandle: String,
      jdbcEngineRequested: Boolean,
      impersonationConf: Map[String, String]): Map[String, String] = {
    var overlay = optimizedConf ++ Map(KYUUBI_SESSION_HANDLE_KEY -> sessionHandle)
    if (jdbcEngineRequested) {
      overlay = overlay ++ impersonationConf
      if (impersonationConf.values.exists(_ == "true")) {
        overlay = overlay -- impersonatedJdbcProtectedKeys(overlay.keySet)
      }
    }
    overlay
  }

  /** Effective engine type: advisor overlay > client > engine profile > server default. */
  private[session] def resolveJdbcEngine(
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
  private[session] def resolveServerFlag(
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
}
