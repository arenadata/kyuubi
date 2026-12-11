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

import org.apache.kyuubi.KyuubiSQLException
import org.apache.kyuubi.client.KyuubiSyncThriftClient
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
   * The client's session settings without [[KyuubiSessionImpl.SERVER_ONLY_CONF_KEYS]] (and,
   * for JDBC sessions, [[KyuubiSessionImpl.JDBC_SERVER_ONLY_CONF_KEYS]]): those come only
   * from the server configuration (defaults, user defaults, engine profiles).
   */
  private val clientConf: Map[String, String] = {
    val jdbcEngine = normalizedConf
      .get(ENGINE_TYPE.key)
      .exists(_.trim.equalsIgnoreCase("JDBC"))
    val (dropped, kept) = KyuubiSessionImpl.partitionServerOnly(normalizedConf, jdbcEngine)
    if (dropped.nonEmpty) {
      warn(s"Ignoring server-only session settings sent by $user: ${dropped.keys.mkString(", ")}")
    }
    kept
  }

  private[kyuubi] val optimizedConf: Map[String, String] = {
    val confOverlay = sessionManager.sessionConfAdvisor.map(_.getConfOverlay(
      user,
      normalizedConf.asJava).asScala).reduce(_ ++ _)
    val mergedConf =
      if (confOverlay != null) {
        clientConf ++ confOverlay
      } else {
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

  optimizedConf.foreach {
    case (USE_CATALOG, _) =>
    case (USE_DATABASE, _) =>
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

        var openEngineSessionConf =
          optimizedConf ++ Map(KYUUBI_SESSION_HANDLE_KEY -> handle.identifier.toString)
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
   * Session settings a client must not choose because they decide which identity the engine
   * uses, or which backend it talks to: with impersonation off, the JDBC engine runs the
   * session in the backend as the Kyuubi service user (Impala delegation, StarRocks EXECUTE
   * AS); the connection settings select that backend and its credentials, and reach the
   * engine process before any session-level check.
   */
  /**
   * Settings only the server may choose for ANY engine: they shape the child-process
   * engine's own identity and frontend authentication, so a client choosing them would
   * inject an identity or open the engine port.
   */
  val SERVER_ONLY_CONF_KEYS: Set[String] = Set(
    "kyuubi.engine.principal",
    "kyuubi.engine.keytab",
    "kyuubi.engine.security.enabled")

  /**
   * JDBC-engine settings a client must not choose (the connection URL/account, the driver,
   * the impersonation switches are the engine operator's business). Dropped only when the
   * session actually resolves to the JDBC engine, so the documented client-facing behavior
   * of the other engines (e.g. `kyuubi.engine.jdbc.session.initialize.sql` on PostgreSQL or
   * `kyuubi.engineEnv.*` on Spark) stays intact; the JDBC engine keeps its own second gate
   * in `checkNoForbiddenSessionConf` for configurations that reach it by other paths.
   */
  val JDBC_SERVER_ONLY_CONF_KEYS: Set[String] = Set(
    ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED.key,
    ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED.key,
    "kyuubi.engine.jdbc.driver.class",
    "kyuubi.engine.jdbc.dialect",
    "kyuubi.engine.jdbc.type",
    "kyuubi.engine.jdbc.initialize.sql",
    "kyuubi.engine.jdbc.session.initialize.sql",
    "kyuubi.engine.jdbc.java.options",
    "kyuubi.engine.jdbc.extra.classpath",
    "kyuubi.engine.jdbc.memory")

  /** JDBC connection settings, a whole family; matched lowercase. */
  val JDBC_SERVER_ONLY_CONF_PREFIXES: Set[String] = Set(
    "kyuubi.engine.jdbc.connection.")

  /**
   * (server-only settings, the rest) of a client session configuration; the JDBC family is
   * dropped only when `jdbcEngine` is set (the session resolves to the JDBC engine).
   */
  private[session] def partitionServerOnly(
      conf: Map[String, String],
      jdbcEngine: Boolean): (Map[String, String], Map[String, String]) =
    conf.partition { case (key, _) =>
      val trimmed = key.trim.toLowerCase(java.util.Locale.ROOT)
      SERVER_ONLY_CONF_KEYS.exists(_.equalsIgnoreCase(trimmed)) ||
      (jdbcEngine &&
        (JDBC_SERVER_ONLY_CONF_KEYS.exists(_.equalsIgnoreCase(trimmed)) ||
          JDBC_SERVER_ONLY_CONF_PREFIXES.exists(trimmed.startsWith)))
    }
}
