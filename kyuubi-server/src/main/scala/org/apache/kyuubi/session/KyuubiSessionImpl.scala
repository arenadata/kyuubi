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
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf._
import org.apache.kyuubi.config.KyuubiConf.EngineOpenOnFailure._
import org.apache.kyuubi.config.KyuubiReservedKeys._
import org.apache.kyuubi.engine.{EngineProfile, EngineProfileResolver, EngineRef, EngineSslPolicy, KyuubiApplicationManager}
import org.apache.kyuubi.events.{EventBus, KyuubiSessionEvent}
import org.apache.kyuubi.ha.HighAvailabilityConf.HA_ENGINE_REF_ID
import org.apache.kyuubi.ha.client.{DiscoveryClient, ServiceNodeInfo}
import org.apache.kyuubi.ha.client.DiscoveryClientProvider._
import org.apache.kyuubi.operation.{Operation, OperationHandle}
import org.apache.kyuubi.operation.log.OperationLog
import org.apache.kyuubi.service.authentication.InternalSecurityAccessor
import org.apache.kyuubi.session.SessionType.SessionType
import org.apache.kyuubi.shaded.hive.service.rpc.thrift._
import org.apache.kyuubi.shaded.thrift.transport.TTransportException
import org.apache.kyuubi.sql.parser.server.KyuubiParser
import org.apache.kyuubi.sql.plan.command.RunnableCommand
import org.apache.kyuubi.util.{EngineSslClientContext, EngineSslUtils, SignUtils}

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
   * The client's session settings without [[KyuubiSessionImpl.SERVER_ONLY_CONF_KEYS]]: those
   * come only from the server configuration (defaults, user defaults, engine profiles).
   */
  private val clientConf: Map[String, String] = {
    val (dropped, kept) = KyuubiSessionImpl.partitionServerOnly(normalizedConf)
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

  @volatile private var _engineSslEnabled: Boolean = false
  private[kyuubi] def engineSslEnabled: Boolean = _engineSslEnabled

  // the trust material of the connections to the engine, defined if they use TLS
  @volatile private var _engineSslClientContext: Option[EngineSslClientContext] = None
  private[kyuubi] def engineSslClientContext: Option[EngineSslClientContext] =
    _engineSslClientContext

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

  /**
   * The trust material to connect to the engine at the given address, None for plaintext. An
   * engine that created its certificate is only trusted with the fingerprint it published.
   */
  private def engineSslContextFor(
      discoveryClient: DiscoveryClient,
      hostPort: (String, Int)): Option[EngineSslClientContext] = {
    val serverConf = sessionManager.getConf
    if (!_engineSslEnabled) {
      None
    } else if (EngineSslUtils.expectsGeneratedCertificates(serverConf)) {
      val fingerprint = engine.getServiceNode(discoveryClient, hostPort)
        .flatMap(_.attributes.get(KYUUBI_ENGINE_CERTIFICATE_FINGERPRINT))
        .getOrElse(throw KyuubiSQLException(
          s"Engine ${hostPort._1}:${hostPort._2} published no TLS certificate fingerprint in " +
            s"service discovery, which ${ENGINE_SSL_ENABLED.key} needs without " +
            s"${ENGINE_SSL_KEYSTORE_PATH.key} and ${ENGINE_SSL_TRUSTSTORE_PATH.key}"))
      Some(EngineSslUtils.fingerprintClientContext(serverConf, fingerprint))
    } else {
      Some(sessionManager.engineSslClientContext)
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
        val (engineSsl, strippedSslKeys) =
          EngineSslPolicy.applyTo(sessionManager.getConf, sessionConf)
        if (strippedSslKeys.nonEmpty) {
          warn(s"Ignoring engine TLS settings for session $handle, only the Kyuubi server " +
            s"configuration applies: ${strippedSslKeys.mkString(", ")}")
        }
        _engineSslEnabled = engineSsl

        var openEngineSessionConf = EngineSslPolicy.withoutEngineSslKeys(optimizedConf) ++
          Map(KYUUBI_SESSION_HANDLE_KEY -> handle.identifier.toString)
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
        var sslMismatchRelaunched = false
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
            val sslContext = engineSslContextFor(discoveryClient, (host, port))
            engineClient = KyuubiSyncThriftClient.createClient(
              user,
              passwd,
              host,
              port,
              sessionConf,
              sslContext)
            _engineSslClientContext = sslContext
            _engineSessionHandle =
              engineClient.openSession(protocol, user, passwd, openEngineSessionConf)
            _client = engineClient
            if (isClosed) {
              shouldRetry = false
              throw KyuubiSQLException(s"KyuubiSession $handle has been closed")
            }
            logSessionInfo(s"Connected to engine [$host:$port]/[${client.engineId.getOrElse("")}]" +
              s" with ${_engineSessionHandle}]" + (if (engineSsl) " over TLS" else ""))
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
              val sslMismatch =
                if (EngineSslPolicy.supports(sessionConf.get(ENGINE_TYPE))) {
                  Try(engine.getServiceNode(discoveryClient, (host, port)).map(_.attributes))
                    .toOption
                    .flatMap(EngineSslPolicy.diagnoseMismatch(
                      engineSsl,
                      _,
                      s"$host:$port",
                      EngineSslUtils.expectsGeneratedCertificates(sessionManager.getConf)))
                } else {
                  None
                }
              sslMismatch match {
                case Some(msg) =>
                  warn(msg, e)
                  deregisterEngine()
                  if (!sslMismatchRelaunched && attempt < maxAttempts && !isClosed) {
                    sslMismatchRelaunched = true
                    Thread.sleep(retryWait)
                    if (isClosed) {
                      throw KyuubiSQLException(s"KyuubiSession $handle has been closed", e)
                    }
                    shouldRetry = true
                  } else {
                    val ke = KyuubiSQLException(msg, e)
                    openSessionError = Some(ke)
                    throw ke
                  }
                case None =>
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
              }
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
   * uses: with Impala impersonation off, the JDBC engine runs the session in Impala as the
   * Kyuubi service user.
   */
  val SERVER_ONLY_CONF_KEYS: Set[String] = Set(ENGINE_JDBC_IMPALA_IMPERSONATION_ENABLED.key)

  /** (server-only settings, the rest) of a client session configuration. */
  private[session] def partitionServerOnly(
      conf: Map[String, String]): (Map[String, String], Map[String, String]) =
    conf.partition { case (key, _) =>
      SERVER_ONLY_CONF_KEYS.exists(_.equalsIgnoreCase(key.trim))
    }
}
