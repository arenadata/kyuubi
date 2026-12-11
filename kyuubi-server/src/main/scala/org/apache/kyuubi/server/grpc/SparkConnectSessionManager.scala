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

package org.apache.kyuubi.server.grpc

import java.util.concurrent.{ConcurrentHashMap, ExecutorService, RejectedExecutionException, ScheduledExecutorService, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong}

import scala.collection.JavaConverters._
import scala.concurrent.duration.Duration
import scala.util.control.NonFatal

import io.grpc.{ManagedChannel, ManagedChannelBuilder}
import io.grpc.netty.{GrpcSslContexts, NegotiationType, NettyChannelBuilder}
import io.netty.handler.ssl.{SslContextBuilder, SslProvider}

import org.apache.kyuubi.{KyuubiException, Logging}
import org.apache.kyuubi.config.KyuubiConf.{CREDENTIALS_CHECK_INTERVAL, CREDENTIALS_PUSH_POOL_SIZE, CREDENTIALS_RENEWAL_INTERVAL, ENGINE_KEEPALIVE_ENABLED, ENGINE_PROFILE, ENGINE_SECURITY_ENABLED, FRONTEND_PROTOCOLS, FrontendProtocols, SESSION_CLOSE_ON_DISCONNECT, SESSION_IDLE_TIMEOUT}
import org.apache.kyuubi.engine.ShareLevel
import org.apache.kyuubi.engine.ShareLevel.ShareLevel
import org.apache.kyuubi.ha.HighAvailabilityConf.HA_ENGINE_REF_ID
import org.apache.kyuubi.service.BackendService
import org.apache.kyuubi.session.{KyuubiSessionImpl, KyuubiSessionManager, SessionHandle}
import org.apache.kyuubi.shaded.hive.service.rpc.thrift.{TGetInfoType, TProtocolVersion}
import org.apache.kyuubi.shaded.spark.connect.proto.SparkConnectServiceGrpc
import org.apache.kyuubi.util.{EngineSslClientContext, ThreadUtils}

class SparkConnectSessionManager(
    backendService: BackendService,
    shareLevel: ShareLevel = ShareLevel.USER) extends Logging {

  // Bounds the retry loop for repeated open races against sessions that go stale.
  final private val MaxResolveAttempts = 3

  /**
   * @param ssl the trust material of the session's connections to the engine, the same as the
   *            Thrift connection's, None for plaintext
   */
  protected def buildChannel(
      connectUrl: String,
      ssl: Option[EngineSslClientContext]): ManagedChannel = {
    val builder: ManagedChannelBuilder[_] = ssl match {
      case Some(ctx) =>
        // There is no plaintext fallback. grpc-netty verifies the engine certificate against
        // the channel authority, the host of connectUrl unless expectedHostname replaces it,
        // unless the trust manager checks a fingerprint instead.
        val sslContext = GrpcSslContexts.configure(SslContextBuilder.forClient(), SslProvider.JDK)
        sslContext.trustManager(ctx.trustManagers.head)
        if (ctx.protocols.nonEmpty) sslContext.protocols(ctx.protocols: _*)
        if (ctx.cipherSuites.nonEmpty) sslContext.ciphers(ctx.cipherSuites.asJava)
        val tlsBuilder = NettyChannelBuilder.forTarget(connectUrl)
          .negotiationType(NegotiationType.TLS)
          .sslContext(sslContext.build())
        ctx.expectedHostname.foreach(tlsBuilder.overrideAuthority)
        tlsBuilder
      case None => ManagedChannelBuilder.forTarget(connectUrl).usePlaintext()
    }
    if (backendService.sessionManager.getConf.get(ENGINE_SECURITY_ENABLED)) {
      builder.intercept(new KyuubiEngineTokenClientInterceptor)
    }
    builder.build()
  }

  private val sessions = new ConcurrentHashMap[String, ConnectSession]()

  // Written under the manager monitor in start()/stop(), read elsewhere without locking.
  @volatile private var credentialsPushPool: Option[ExecutorService] = None
  @volatile private var engineKeepAlivePool: Option[ExecutorService] = None
  @volatile private var engineKeepAliveScheduler: Option[ScheduledExecutorService] = None
  @volatile private var credentialsChecker: Option[ScheduledExecutorService] = None
  @volatile private var credentialsActivityWindow: Long = 0L
  @volatile private var engineKeepAliveEnabled: Boolean = true

  // How long an in-flight ping may run before its session stops being pinged. Exposed for
  // testing. The floor keeps a slow engine (a GC pause, a lost batch) from ending its chain.
  @volatile private[grpc] var keepAliveStuckThresholdMs: Long = 60000L

  private def isStale(session: ConnectSession): Boolean = session.kyuubiSession.isClosed

  private def shutdownQuietly(session: ConnectSession, connectSessionId: String): Unit = {
    try {
      session.channel.shutdownNow()
    } catch {
      case NonFatal(e) => warn(s"Error shutting down channel for session $connectSessionId", e)
    }
  }

  /**
   * Marks the Connect session as active and pushes fresh credentials to the engine, which
   * keeps the backend session open under Connect traffic. The push runs off the gRPC thread.
   */
  private def touch(session: ConnectSession): Unit = {
    session.lastActivityTime = System.currentTimeMillis()
    val kyuubiSession = session.kyuubiSession
    if (!kyuubiSession.isClosed) {
      kyuubiSession.touchAccess()
      scheduleCredentialsPush(session)
    }
  }

  /** Enqueues the push unless one is already queued or running, one task per session. */
  private def scheduleCredentialsPush(session: ConnectSession): Unit = {
    credentialsPushPool.foreach { pool =>
      if (session.pushInFlight.compareAndSet(false, true)) {
        try {
          pool.execute(() => pushCredentials(session))
        } catch {
          case _: RejectedExecutionException =>
            session.pushInFlight.set(false)
          case NonFatal(e) =>
            session.pushInFlight.set(false)
            warn(s"Error scheduling credentials push for session ${session.connectSessionId}", e)
        }
      }
    }
  }

  /** Sends the credentials through the Hadoop epoch gate, the only Hadoop-specific step. */
  private[grpc] def sendCredentials(session: ConnectSession): Unit = {
    val kyuubiSession = session.kyuubiSession
    backendService.sessionManager match {
      case sessionManager: KyuubiSessionManager =>
        if (!kyuubiSession.isClosed && kyuubiSession.client != null) {
          sessionManager.credentialsManager.sendCredentialsIfNeeded(
            session.kyuubiHandle.identifier.toString,
            kyuubiSession.engine.appUser,
            kyuubiSession.client.sendCredentials)
        }
      case other =>
        debug(s"Credentials push skipped for session ${session.connectSessionId}: " +
          s"unexpected session manager ${other.getClass.getName}")
    }
  }

  private[grpc] def pushCredentials(session: ConnectSession): Unit = {
    try {
      sendCredentials(session)
    } catch {
      case NonFatal(e) =>
        warn(s"Error sending credentials to session ${session.connectSessionId}", e)
    } finally {
      // A push racing with close can re-add the epoch entry, so drop it again.
      try {
        backendService.sessionManager match {
          case sessionManager: KyuubiSessionManager =>
            if (session.kyuubiSession.isClosed) {
              sessionManager.credentialsManager
                .removeSessionCredentialsEpoch(session.kyuubiHandle.identifier.toString)
            }
          case _ =>
        }
      } finally {
        session.pushInFlight.set(false)
      }
    }
  }

  /** Pushes fresh credentials to Connect sessions that are still in active use. */
  private[grpc] def checkActiveSessions(): Unit = {
    val now = System.currentTimeMillis()
    sessions.asScala.foreach { case (connectSessionId, session) =>
      val kyuubiSession = session.kyuubiSession
      if (kyuubiSession.isClosed) {
        // The backend session was closed by the timeout checker, drop the stale entry.
        if (sessions.remove(connectSessionId, session)) {
          shutdownQuietly(session, connectSessionId)
        }
      } else {
        if (session.activeCalls.get() > 0 ||
          now - session.lastActivityTime <= credentialsActivityWindow) {
          scheduleCredentialsPush(session)
        }
      }
    }
  }

  // The engine-side session idle timeout defaults to the same kyuubi.session.idle.timeout as
  // the server, and nothing in the Connect path refreshes the engine-side counters, so an
  // engine closes its session and self-stops even under live Connect traffic. Ping through
  // the session Thrift client at half of that timeout on a per-session schedule, so a
  // session conf override of the timeout does not depend on the server-level check
  // interval. The engine honors a session conf override of the timeout, so read the
  // effective value from the session conf.
  private[grpc] def engineKeepAlivePeriod(session: ConnectSession): Long =
    math.max(1000L, session.kyuubiSession.sessionConf.get(SESSION_IDLE_TIMEOUT) / 2)

  /** Starts the per-session keep alive chain, the first ping goes out right away. */
  private def startEngineKeepAlive(session: ConnectSession): Unit = {
    if (!engineKeepAliveEnabled) {
      return
    }
    engineKeepAliveScheduler.foreach { scheduler =>
      // The idle timeout conf is validated to be at least 3 seconds, skip the chain
      // defensively if a session conf override disables the timeout altogether.
      if (session.kyuubiSession.sessionConf.get(SESSION_IDLE_TIMEOUT) > 0) {
        try {
          scheduler.execute(() => engineKeepAliveTick(session))
        } catch {
          // A concurrent stop() rejected the first tick, the chain dies with the shutdown.
          case _: RejectedExecutionException =>
        }
      }
    }
  }

  /**
   * One chain step, runs on the keep alive scheduler thread: submit a ping unless one is
   * still in flight, stop the chain when a ping hangs past the stuck threshold, otherwise
   * schedule the next step at the session's own keep alive period.
   */
  private[grpc] def engineKeepAliveTick(session: ConnectSession): Unit = {
    // The chain dies with the session: a closed backend session or a removed map entry.
    // Reference equality, so a reopened session does not inherit the old chain.
    def chainAlive: Boolean =
      !session.kyuubiSession.isClosed && (sessions.get(session.connectSessionId) eq session)

    if (!chainAlive) {
      return
    }
    var stuck = false
    if (session.keepAliveInFlight.get) {
      // The start time is written by this scheduler thread right after the dispatch CAS,
      // so an in-flight ping always has a fresh, nonzero start. The worker never touches
      // it, which keeps this read race-free. Elapsed time uses nanoTime so a wall clock
      // jump cannot falsely stick a healthy session.
      val start = session.keepAliveStartTime.get()
      val runningMs = if (start == 0L) 0L else (System.nanoTime() - start) / 1000000L
      if (runningMs > math.max(2 * engineKeepAlivePeriod(session), keepAliveStuckThresholdMs)) {
        stuck = true
        warn(s"Engine keep alive ping for Connect session ${session.connectSessionId} has " +
          s"been in flight for $runningMs ms, stop pinging this session")
      }
    } else {
      engineKeepAlivePool.foreach { pool =>
        if (session.keepAliveInFlight.compareAndSet(false, true)) {
          session.keepAliveStartTime.set(System.nanoTime())
          try {
            pool.execute(() => engineKeepAlive(session))
          } catch {
            case _: RejectedExecutionException =>
              session.keepAliveInFlight.set(false)
            case NonFatal(e) =>
              session.keepAliveInFlight.set(false)
              warn(s"Error scheduling engine keep alive for session ${session.connectSessionId}", e)
          }
        }
      }
    }
    if (!stuck && chainAlive) {
      engineKeepAliveScheduler.foreach { scheduler =>
        try {
          scheduler.schedule(
            new Runnable {
              override def run(): Unit = engineKeepAliveTick(session)
            },
            engineKeepAlivePeriod(session),
            TimeUnit.MILLISECONDS)
        } catch {
          // A concurrent stop() rejected the tick, the chain dies with the shutdown.
          case _: RejectedExecutionException =>
        }
      }
    }
  }

  private[grpc] def engineKeepAlive(session: ConnectSession): Unit = {
    val kyuubiSession = session.kyuubiSession
    val client = kyuubiSession.client
    try {
      if (!kyuubiSession.isClosed && client != null) {
        client.getInfo(TGetInfoType.CLI_SERVER_NAME)
      }
    } catch {
      case NonFatal(e) if !kyuubiSession.isClosed =>
        warn(
          s"Error keeping alive engine session ${session.kyuubiHandle} for " +
            s"Connect session ${session.connectSessionId}",
          e)
    } finally {
      // The start time is left as dispatched: the scheduler thread overwrites it on the
      // next dispatch CAS, and clearing it here would race the stuck check with a huge
      // elapsed value.
      session.keepAliveInFlight.set(false)
    }
  }

  /**
   * Starts the credential-push pool, the keep alive pool and the checker.
   * A no-op for non-server managers.
   */
  def start(): Unit = synchronized {
    if (credentialsPushPool.isDefined) {
      return
    }
    backendService.sessionManager match {
      case sessionManager: KyuubiSessionManager =>
        val conf = sessionManager.getConf
        credentialsActivityWindow = conf.get(CREDENTIALS_RENEWAL_INTERVAL)
        engineKeepAliveEnabled = conf.get(ENGINE_KEEPALIVE_ENABLED)
        // Cap the cadence at the renewal interval, floor it at 1s (no >0 validator).
        val cadence = math.max(
          1000L,
          math.min(conf.get(CREDENTIALS_CHECK_INTERVAL), credentialsActivityWindow))
        val poolSize = conf.get(CREDENTIALS_PUSH_POOL_SIZE)
        // A capped elastic pool: a push that does not fit the cap is rejected and retried
        // on the next checker tick, so hung engines cannot queue pushes behind them.
        val pool =
          ThreadUtils.newDaemonCachedThreadPool("connect-credentials-push", poolSize)
        credentialsPushPool = Some(pool)
        // Keep alive pings run on their own cached pool so a hung engine cannot starve
        // credential pushes and pushes cannot delay pings. A hung ping pins one thread
        // and the per-session chain stops re-submitting past the stuck threshold.
        engineKeepAlivePool =
          Some(ThreadUtils.newDaemonCachedThreadPool("connect-engine-keep-alive"))
        // The chain scheduler cancels its pending one-shot pings on shutdown, so stop()
        // does not wait out the next scheduled ping.
        engineKeepAliveScheduler = Some(
          ThreadUtils.newDaemonSingleThreadScheduledExecutor(
            "connect-engine-keep-alive-scheduler",
            executeExistingDelayedTasksAfterShutdown = false))
        val checker = ThreadUtils.newDaemonSingleThreadScheduledExecutor(
          "spark-connect-credentials-checker")
        credentialsChecker = Some(checker)
        ThreadUtils.scheduleTolerableRunnableWithFixedDelay(
          checker,
          new Runnable {
            override def run(): Unit = checkActiveSessions()
          },
          cadence,
          cadence,
          TimeUnit.MILLISECONDS)
        info(s"Spark Connect session manager started: credential pushes every $cadence ms, " +
          s"active window ${credentialsActivityWindow} ms, push pool cap $poolSize")
      case other =>
        warn(s"Connect credential pushes are disabled: unexpected session manager " +
          s"${other.getClass.getName}")
    }
  }

  def stop(): Unit = synchronized {
    // Stop the checker first so its ticks cannot land in the shutting-down push pool.
    credentialsChecker.foreach { checker =>
      ThreadUtils.shutdown(checker, Duration(3, TimeUnit.SECONDS))
    }
    credentialsChecker = None
    // Stop the chain scheduler next so no tick can reach the shutting-down keep alive pool.
    // Pending one-shot pings are cancelled by the executor policy, no waiting them out.
    engineKeepAliveScheduler.foreach { scheduler =>
      ThreadUtils.shutdown(scheduler, Duration(3, TimeUnit.SECONDS))
    }
    engineKeepAliveScheduler = None
    credentialsPushPool.foreach { pool =>
      ThreadUtils.shutdown(pool, Duration(3, TimeUnit.SECONDS))
    }
    credentialsPushPool = None
    engineKeepAlivePool.foreach { pool =>
      ThreadUtils.shutdown(pool, Duration(3, TimeUnit.SECONDS))
    }
    engineKeepAlivePool = None
  }

  def getOrOpen(
      sessionId: String,
      username: String): ConnectSession = {
    var attempts = 0
    var resolved: Option[ConnectSession] = None
    while (resolved.isEmpty) {
      attempts += 1
      val cached = Option(sessions.get(sessionId))
      cached.filterNot(isStale) match {
        case Some(session) =>
          resolved = Some(session)
        case None =>
          // The cache missed or the backend session was closed, drop the stale entry.
          cached.foreach { staleSession =>
            if (sessions.remove(sessionId, staleSession)) {
              shutdownQuietly(staleSession, sessionId)
            }
          }
          resolved = openConnectSession(sessionId, username)
          if (resolved.isEmpty && attempts >= MaxResolveAttempts) {
            throw new KyuubiException(
              s"Concurrent reopen races kept resolving a stale Connect session $sessionId")
          }
      }
    }
    val session = resolved.get
    touch(session)
    session
  }

  private def openConnectSession(sessionId: String, username: String): Option[ConnectSession] = {
    val handle = backendService.openSession(
      TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V10,
      username,
      "",
      "",
      Map(FRONTEND_PROTOCOLS.key -> FrontendProtocols.SPARK_CONNECT.toString) ++
        (if (shareLevel == ShareLevel.CONNECTION) Map(
           HA_ENGINE_REF_ID.key -> sessionId,
           SESSION_CLOSE_ON_DISCONNECT.key -> "false")
         else Map.empty) ++
        // Client-selected engine profile, e.g. sc://host:port/;kyuubi.engine.profile=spark42,
        // forwarded from the kyuubi.engine.profile gRPC header by SparkConnectAuthInterceptor.
        Option(SparkConnectAuthInterceptor.ENGINE_PROFILE_KEY.get())
          .map(ENGINE_PROFILE.key -> _).toMap)
    try {
      val kyuubiSession = backendService.sessionManager.getSession(handle) match {
        case s: KyuubiSessionImpl => s
        case other => throw new KyuubiException(
            s"Unexpected session type for Connect session $sessionId: " +
              Option(other).map(o => o.getClass.getName).getOrElse("null"))
      }
      kyuubiSession.waitForEngineLaunched()
      // Drop the launch operation so opHandleSet empties and a Connect-only session can go
      // idle. Connect clients never poll the handle, unlike Thrift and JDBC OpenSession.
      try {
        Option(kyuubiSession.launchEngineOp).foreach { op =>
          kyuubiSession.closeOperation(op.getHandle)
        }
      } catch {
        case NonFatal(e) =>
          warn(s"Error releasing launch engine operation for session $handle", e)
      }
      val connectUrl = kyuubiSession.engineConnectUrl.getOrElse(
        throw new KyuubiException(
          s"Engine for Connect session $sessionId did not register a Connect URL"))
      val channel = buildChannel(connectUrl, kyuubiSession.engineSslClientContext)
      val session = ConnectSession(
        sessionId,
        handle,
        kyuubiSession,
        channel,
        SparkConnectServiceGrpc.newStub(channel))
      val existing = sessions.putIfAbsent(sessionId, session)
      if (existing == null) {
        startEngineKeepAlive(session)
        Some(session)
      } else {
        // A concurrent RPC won the race. Guard the cleanup, a failure here would close the
        // winning session again. Keep the winner unless it is stale.
        try {
          channel.shutdownNow()
        } catch {
          case NonFatal(e) =>
            warn(s"Error shutting down losing channel for session $sessionId", e)
        }
        try {
          backendService.closeSession(handle)
        } catch {
          case NonFatal(e) =>
            warn(s"Error closing losing backend session $handle for Connect session $sessionId", e)
        }
        if (isStale(existing)) None else Some(existing)
      }
    } catch {
      case NonFatal(e) =>
        backendService.closeSession(handle)
        throw e
    }
  }

  def get(sessionId: String): Option[ConnectSession] =
    Option(sessions.get(sessionId)).filterNot(isStale)

  // Client-initiated disconnect: sends Thrift CloseSession so the engine stops immediately.
  def release(sessionId: String, closeKyuubiSession: Boolean = true): Unit = {
    Option(sessions.remove(sessionId)).foreach { s =>
      shutdownQuietly(s, sessionId)
      if (closeKyuubiSession) {
        try {
          backendService.closeSession(s.kyuubiHandle)
        } catch {
          case NonFatal(e) =>
            warn(s"Error closing Kyuubi session for Connect session $sessionId: $e")
        }
      }
    }
  }

  // Server shutdown: for CONNECTION share level, skip Thrift CloseSession so the engine gets
  // a grace period (TCP drop triggers handleDisconnect) and can survive for HA failover.
  def closeAll(): Unit = {
    sessions.keys().asScala.toSeq.foreach { sessionId =>
      Option(sessions.remove(sessionId)).foreach { s =>
        shutdownQuietly(s, sessionId)
        if (shareLevel != ShareLevel.CONNECTION) {
          try {
            backendService.closeSession(s.kyuubiHandle)
          } catch {
            case NonFatal(e) =>
              warn(s"Error closing Kyuubi session for Connect session $sessionId: $e")
          }
        }
      }
    }
  }
}

/**
 * A cached Spark Connect session: the backend [[KyuubiSessionImpl]] opened once per Spark
 * Connect `session_id` plus the channel and stub to the engine's Connect service.
 */
case class ConnectSession(
    connectSessionId: String,
    kyuubiHandle: SessionHandle,
    kyuubiSession: KyuubiSessionImpl,
    channel: ManagedChannel,
    stub: SparkConnectServiceGrpc.SparkConnectServiceStub) {

  @volatile var lastActivityTime: Long = System.currentTimeMillis()

  // One outstanding Connect RPC, unary or streaming. The credentials checker uses it to
  // tell a live session from an idle one.
  val activeCalls: AtomicInteger = new AtomicInteger()

  val pushInFlight: AtomicBoolean = new AtomicBoolean()

  val keepAliveInFlight: AtomicBoolean = new AtomicBoolean()

  // When the current keep alive ping started, as nanoTime, 0 when none is running.
  // Written only by the keep alive scheduler thread right after the dispatch CAS. The
  // ping worker never touches it, the next dispatch overwrites the value.
  val keepAliveStartTime: AtomicLong = new AtomicLong()
}
