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

import java.util.concurrent.CountDownLatch

import io.grpc.{Context, ManagedChannel}
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.{any, eq => meq}
import org.mockito.Mockito.{atLeast, atLeastOnce, doAnswer, doNothing, doThrow, never, times, verify, verifyNoInteractions, when}
import org.scalatestplus.mockito.MockitoSugar

import org.apache.kyuubi.{KyuubiException, KyuubiFunSuite}
import org.apache.kyuubi.client.KyuubiSyncThriftClient
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf.ENGINE_KEEPALIVE_ENABLED
import org.apache.kyuubi.config.KyuubiConf.ENGINE_PROFILE
import org.apache.kyuubi.config.KyuubiConf.SESSION_IDLE_TIMEOUT
import org.apache.kyuubi.credentials.HadoopCredentialsManager
import org.apache.kyuubi.engine.EngineRef
import org.apache.kyuubi.service.BackendService
import org.apache.kyuubi.session.{KyuubiSessionImpl, KyuubiSessionManager, Session, SessionHandle}
import org.apache.kyuubi.session.SessionManager
import org.apache.kyuubi.util.EngineSslClientContext

class SparkConnectSessionManagerSuite extends KyuubiFunSuite with MockitoSugar {

  private def makeManager(
      backendService: BackendService,
      channel: ManagedChannel): SparkConnectSessionManager =
    new SparkConnectSessionManager(backendService) {
      override protected def buildChannel(
          connectUrl: String,
          ssl: Option[EngineSslClientContext]): ManagedChannel = channel
    }

  /** Open a session via getOrOpen with mocked dependencies. */
  private def openSession(
      manager: SparkConnectSessionManager,
      backendService: BackendService,
      sessionId: String): SessionHandle = {
    val handle = SessionHandle(java.util.UUID.randomUUID())
    val sessionMgr = mock[SessionManager]
    val kyuubiSession = mock[KyuubiSessionImpl]
    when(backendService.openSession(any(), any(), any(), any(), any())).thenReturn(handle)
    when(backendService.sessionManager).thenReturn(sessionMgr)
    when(sessionMgr.getSession(handle)).thenReturn(kyuubiSession)
    doNothing().when(kyuubiSession).waitForEngineLaunched()
    when(kyuubiSession.engineConnectUrl).thenReturn(Some("localhost:1"))
    manager.getOrOpen(sessionId, "john")
    handle
  }

  test("release: shut down channel and closes backend session") {
    val backendService = mock[BackendService]
    val channel = mock[ManagedChannel]
    val manager = makeManager(backendService, channel)
    val handle = openSession(manager, backendService, "s1")

    manager.release("s1")

    verify(channel).shutdownNow()
    verify(backendService).closeSession(handle)
  }

  test("release: unknown session is no-op") {
    val backendService = mock[BackendService]
    val manager = makeManager(backendService, mock[ManagedChannel])

    manager.release("nonexistent")

    verifyNoInteractions(backendService)
  }

  test("release: channel.shutdownNow throws, backend session still closed") {
    val backendService = mock[BackendService]
    val channel = mock[ManagedChannel]
    val manager = makeManager(backendService, channel)
    openSession(manager, backendService, "s1")
    doThrow(new RuntimeException("shutdown failed")).when(channel).shutdownNow()

    manager.release("s1")

    verify(backendService).closeSession(any())
  }

  test("release: backendService.closeSession throws, does not rethrow") {
    val backendService = mock[BackendService]
    val channel = mock[ManagedChannel]
    val manager = makeManager(backendService, channel)
    openSession(manager, backendService, "s1")
    doThrow(new RuntimeException("close failed")).when(backendService).closeSession(any())

    manager.release("s1")

    verify(channel).shutdownNow()
  }

  test("getOrOpen: second call with same sessionId returns cached session") {
    val backendService = mock[BackendService]
    val manager = makeManager(backendService, mock[ManagedChannel])
    openSession(manager, backendService, "s1")

    manager.getOrOpen("s1", "john")

    verify(backendService, times(1)).openSession(any(), any(), any(), any(), any())
  }

  test("getOrOpen: forwards engine profile from gRPC context into session conf") {
    val backendService = mock[BackendService]
    val manager = makeManager(backendService, mock[ManagedChannel])
    val handle = SessionHandle(java.util.UUID.randomUUID())
    val sessionMgr = mock[SessionManager]
    val kyuubiSession = mock[KyuubiSessionImpl]
    val confCaptor = ArgumentCaptor.forClass(classOf[Map[String, String]])
    when(backendService.openSession(any(), any(), any(), any(), confCaptor.capture()))
      .thenReturn(handle)
    when(backendService.sessionManager).thenReturn(sessionMgr)
    when(sessionMgr.getSession(handle)).thenReturn(kyuubiSession)
    doNothing().when(kyuubiSession).waitForEngineLaunched()
    when(kyuubiSession.engineConnectUrl).thenReturn(Some("localhost:1"))

    // Stands in for SparkConnectAuthInterceptor having read the kyuubi.engine.profile header,
    // e.g. after an HA failover reconnect landing on a different, cold KyuubiServer instance.
    val ctx = Context.current().withValue(SparkConnectAuthInterceptor.ENGINE_PROFILE_KEY, "spark42")
    val previous = ctx.attach()
    try {
      manager.getOrOpen("s1", "john")
    } finally {
      ctx.detach(previous)
    }

    assert(confCaptor.getValue.get(ENGINE_PROFILE.key) === Some("spark42"))
  }

  test("getOrOpen: no engine profile in context leaves session conf unset") {
    val backendService = mock[BackendService]
    val manager = makeManager(backendService, mock[ManagedChannel])
    val handle = SessionHandle(java.util.UUID.randomUUID())
    val sessionMgr = mock[SessionManager]
    val kyuubiSession = mock[KyuubiSessionImpl]
    val confCaptor = ArgumentCaptor.forClass(classOf[Map[String, String]])
    when(backendService.openSession(any(), any(), any(), any(), confCaptor.capture()))
      .thenReturn(handle)
    when(backendService.sessionManager).thenReturn(sessionMgr)
    when(sessionMgr.getSession(handle)).thenReturn(kyuubiSession)
    doNothing().when(kyuubiSession).waitForEngineLaunched()
    when(kyuubiSession.engineConnectUrl).thenReturn(Some("localhost:1"))

    manager.getOrOpen("s1", "john")

    assert(confCaptor.getValue.get(ENGINE_PROFILE.key) === None)
  }

  test("getOrOpen: unexpected session type closes backend session") {
    val backendService = mock[BackendService]
    val manager = makeManager(backendService, mock[ManagedChannel])
    val handle = SessionHandle(java.util.UUID.randomUUID())
    val sessionMgr = mock[SessionManager]
    when(backendService.openSession(any(), any(), any(), any(), any())).thenReturn(handle)
    when(backendService.sessionManager).thenReturn(sessionMgr)
    when(sessionMgr.getSession(handle)).thenReturn(mock[Session])

    intercept[KyuubiException] {
      manager.getOrOpen("s1", "john")
    }

    verify(backendService).closeSession(handle)
  }

  test("getOrOpen: close backend session if engine does not register a Connect URL") {
    val backendService = mock[BackendService]
    val manager = makeManager(backendService, mock[ManagedChannel])
    val handle = SessionHandle(java.util.UUID.randomUUID())
    val sessionMgr = mock[SessionManager]
    val kyuubiSession = mock[KyuubiSessionImpl]
    when(backendService.openSession(any(), any(), any(), any(), any())).thenReturn(handle)
    when(backendService.sessionManager).thenReturn(sessionMgr)
    when(sessionMgr.getSession(handle)).thenReturn(kyuubiSession)
    doNothing().when(kyuubiSession).waitForEngineLaunched()
    when(kyuubiSession.engineConnectUrl).thenReturn(None)

    intercept[org.apache.kyuubi.KyuubiException] {
      manager.getOrOpen("s1", "john")
    }

    verify(backendService).closeSession(handle)
  }

  test("closeAll: release all sessions") {
    val backendService = mock[BackendService]
    val ch1 = mock[ManagedChannel]
    val ch2 = mock[ManagedChannel]
    var callCount = 0
    val manager = new SparkConnectSessionManager(backendService) {
      override protected def buildChannel(
          connectUrl: String,
          ssl: Option[EngineSslClientContext]): ManagedChannel = {
        callCount += 1
        if (callCount == 1) ch1 else ch2
      }
    }
    openSession(manager, backendService, "s1")
    openSession(manager, backendService, "s2")

    manager.closeAll()

    verify(ch1).shutdownNow()
    verify(ch2).shutdownNow()
    verify(backendService, times(2)).closeSession(any())
  }

  test("getOrOpen: stale cached entry is replaced with a fresh backend session") {
    val backendService = mock[BackendService]
    val ch1 = mock[ManagedChannel]
    val ch2 = mock[ManagedChannel]
    var callCount = 0
    val manager = new SparkConnectSessionManager(backendService) {
      override protected def buildChannel(
          connectUrl: String,
          ssl: Option[EngineSslClientContext]): ManagedChannel = {
        callCount += 1
        if (callCount == 1) ch1 else ch2
      }
    }
    val h1 = SessionHandle(java.util.UUID.randomUUID())
    val h2 = SessionHandle(java.util.UUID.randomUUID())
    val sessionMgr = mock[SessionManager]
    val staleSession = mock[KyuubiSessionImpl]
    val freshSession = mock[KyuubiSessionImpl]
    when(backendService.openSession(any(), any(), any(), any(), any()))
      .thenReturn(h1, h2)
    when(backendService.sessionManager).thenReturn(sessionMgr)
    when(sessionMgr.getSession(h1)).thenReturn(staleSession)
    when(sessionMgr.getSession(h2)).thenReturn(freshSession)
    when(staleSession.engineConnectUrl).thenReturn(Some("localhost:1"))
    when(freshSession.engineConnectUrl).thenReturn(Some("localhost:1"))

    val first = manager.getOrOpen("s1", "john")
    assert(first.kyuubiHandle === h1)

    // The backend session behind the cache was closed, e.g. by the session timeout checker.
    when(staleSession.isClosed).thenReturn(true)
    val reopened = manager.getOrOpen("s1", "john")

    assert(reopened.kyuubiHandle === h2)
    verify(ch1).shutdownNow()
    verify(backendService, times(2)).openSession(any(), any(), any(), any(), any())
  }

  test("getOrOpen: marks the session accessed with a credentials push pending") {
    val backendService = mock[BackendService]
    val manager = makeManager(backendService, mock[ManagedChannel])
    val handle = SessionHandle(java.util.UUID.randomUUID())
    val sessionMgr = mock[SessionManager]
    val kyuubiSession = mock[KyuubiSessionImpl]
    when(backendService.openSession(any(), any(), any(), any(), any())).thenReturn(handle)
    when(backendService.sessionManager).thenReturn(sessionMgr)
    when(sessionMgr.getSession(handle)).thenReturn(kyuubiSession)
    when(kyuubiSession.engineConnectUrl).thenReturn(Some("localhost:1"))

    val before = System.currentTimeMillis()
    val session = manager.getOrOpen("s1", "john")

    assert(session.lastActivityTime >= before)
    verify(kyuubiSession).touchAccess()
  }

  test("get: closed backend session is filtered out") {
    val backendService = mock[BackendService]
    val manager = makeManager(backendService, mock[ManagedChannel])
    val handle = SessionHandle(java.util.UUID.randomUUID())
    val sessionMgr = mock[SessionManager]
    val kyuubiSession = mock[KyuubiSessionImpl]
    when(backendService.openSession(any(), any(), any(), any(), any())).thenReturn(handle)
    when(backendService.sessionManager).thenReturn(sessionMgr)
    when(sessionMgr.getSession(handle)).thenReturn(kyuubiSession)
    when(kyuubiSession.engineConnectUrl).thenReturn(Some("localhost:1"))

    assert(manager.get("s1").isEmpty)
    manager.getOrOpen("s1", "john")
    assert(manager.get("s1").isDefined)
    when(kyuubiSession.isClosed).thenReturn(true)
    // releaseExecute treats a missing session as a no-op instead of proxying into a dead channel
    assert(manager.get("s1").isEmpty)
  }

  test("pushCredentials: sends credentials and cleans the epoch map on a closed session") {
    val backendService = mock[BackendService]
    val manager = makeManager(backendService, mock[ManagedChannel])
    val handle = SessionHandle(java.util.UUID.randomUUID())
    val kyuubiSessionManager = mock[KyuubiSessionManager]
    val credentialsManager = mock[HadoopCredentialsManager]
    val kyuubiSession = mock[KyuubiSessionImpl]
    val engine = mock[EngineRef]
    val client = mock[KyuubiSyncThriftClient]
    when(backendService.openSession(any(), any(), any(), any(), any())).thenReturn(handle)
    when(backendService.sessionManager).thenReturn(kyuubiSessionManager)
    when(kyuubiSessionManager.getSession(handle)).thenReturn(kyuubiSession)
    when(kyuubiSessionManager.credentialsManager).thenReturn(credentialsManager)
    when(kyuubiSession.engineConnectUrl).thenReturn(Some("localhost:1"))
    when(kyuubiSession.engine).thenReturn(engine)
    when(engine.appUser).thenReturn("john")
    when(kyuubiSession.client).thenReturn(client)

    val session = manager.getOrOpen("s1", "john")
    manager.pushCredentials(session)

    verify(credentialsManager).sendCredentialsIfNeeded(
      meq(handle.identifier.toString),
      meq("john"),
      any())

    // A closed backend session skips the push and re-drops the epoch entry (push/close race).
    when(kyuubiSession.isClosed).thenReturn(true)
    manager.pushCredentials(session)

    verify(credentialsManager, times(1)).sendCredentialsIfNeeded(any(), any(), any())
    verify(credentialsManager).removeSessionCredentialsEpoch(handle.identifier.toString)
  }

  test("checkActiveSessions: drops entries whose backend session is closed") {
    val backendService = mock[BackendService]
    val channel = mock[ManagedChannel]
    val manager = makeManager(backendService, channel)
    val handle = SessionHandle(java.util.UUID.randomUUID())
    val sessionMgr = mock[SessionManager]
    val kyuubiSession = mock[KyuubiSessionImpl]
    when(backendService.sessionManager).thenReturn(sessionMgr)
    when(backendService.openSession(any(), any(), any(), any(), any())).thenReturn(handle)
    when(sessionMgr.getSession(handle)).thenReturn(kyuubiSession)
    when(kyuubiSession.engineConnectUrl).thenReturn(Some("localhost:1"))
    manager.getOrOpen("s1", "john")

    when(kyuubiSession.isClosed).thenReturn(true)
    manager.checkActiveSessions()

    verify(channel).shutdownNow()
    // the stale entry is gone: the next request opens a fresh backend session
    manager.getOrOpen("s1", "john")
    verify(backendService, times(2)).openSession(any(), any(), any(), any(), any())
  }

  test("engineKeepAlive: pings the engine session and skips closed ones") {
    val backendService = mock[BackendService]
    val manager = makeManager(backendService, mock[ManagedChannel])
    val handle = SessionHandle(java.util.UUID.randomUUID())
    val sessionMgr = mock[SessionManager]
    val kyuubiSession = mock[KyuubiSessionImpl]
    val client = mock[KyuubiSyncThriftClient]
    when(backendService.openSession(any(), any(), any(), any(), any())).thenReturn(handle)
    when(backendService.sessionManager).thenReturn(sessionMgr)
    when(sessionMgr.getSession(handle)).thenReturn(kyuubiSession)
    when(kyuubiSession.engineConnectUrl).thenReturn(Some("localhost:1"))
    when(kyuubiSession.client).thenReturn(client)

    val session = manager.getOrOpen("s1", "john")
    manager.engineKeepAlive(session)
    verify(client).getInfo(any())

    when(kyuubiSession.isClosed).thenReturn(true)
    manager.engineKeepAlive(session)
    verify(client, times(1)).getInfo(any())
  }

  test("engineKeepAlivePeriod follows the session conf override of the idle timeout") {
    val backendService = mock[BackendService]
    val manager = makeManager(backendService, mock[ManagedChannel])
    val handle = SessionHandle(java.util.UUID.randomUUID())
    val sessionMgr = mock[SessionManager]
    val kyuubiSession = mock[KyuubiSessionImpl]
    when(backendService.openSession(any(), any(), any(), any(), any())).thenReturn(handle)
    when(backendService.sessionManager).thenReturn(sessionMgr)
    when(sessionMgr.getSession(handle)).thenReturn(kyuubiSession)
    when(kyuubiSession.engineConnectUrl).thenReturn(Some("localhost:1"))
    when(kyuubiSession.sessionConf).thenReturn(
      KyuubiConf(loadSysDefault = false).set(SESSION_IDLE_TIMEOUT, 300000L))

    val session = manager.getOrOpen("s1", "john")
    // Half of the 5 minute override. The period never involves the server level conf, so
    // a session the engine closes after 5 minutes is pinged in time even on a server
    // whose own idle timeout and check interval are hours.
    assert(manager.engineKeepAlivePeriod(session) === 150000L)
  }

  test("engine keep alive: the first ping goes out at once and the period is the session's") {
    val backendService = mock[BackendService]
    val kyuubiSessionManager = mock[KyuubiSessionManager]
    val client = mock[KyuubiSyncThriftClient]
    when(backendService.sessionManager).thenReturn(kyuubiSessionManager)
    when(kyuubiSessionManager.getConf).thenReturn(KyuubiConf(loadSysDefault = false))
    val manager = makeManager(backendService, mock[ManagedChannel])
    val handle = SessionHandle(java.util.UUID.randomUUID())
    val kyuubiSession = mock[KyuubiSessionImpl]
    when(backendService.openSession(any(), any(), any(), any(), any())).thenReturn(handle)
    when(kyuubiSessionManager.getSession(handle)).thenReturn(kyuubiSession)
    when(kyuubiSession.engineConnectUrl).thenReturn(Some("localhost:1"))
    // The ping period follows the session conf override of the idle timeout, which the
    // engine honors, not the server level conf default of 6 hours.
    when(kyuubiSession.sessionConf).thenReturn(
      KyuubiConf(loadSysDefault = false).set(SESSION_IDLE_TIMEOUT, 300000L))
    when(kyuubiSession.client).thenReturn(client)

    manager.start()
    try {
      manager.getOrOpen("s1", "john")
      // The first ping is chained with no delay, it does not wait for a checker tick.
      eventually {
        verify(client, atLeastOnce()).getInfo(any())
      }
      // The next ping follows the session conf override (300s / 2), so no second ping
      // lands inside the test window, and the checker tick does not re-trigger pings either.
      manager.checkActiveSessions()
      verify(client, times(1)).getInfo(any())
    } finally {
      manager.stop()
    }
  }

  test("engine keep alive: can be disabled") {
    val backendService = mock[BackendService]
    val kyuubiSessionManager = mock[KyuubiSessionManager]
    val client = mock[KyuubiSyncThriftClient]
    when(backendService.sessionManager).thenReturn(kyuubiSessionManager)
    when(kyuubiSessionManager.getConf).thenReturn(
      KyuubiConf(loadSysDefault = false).set(ENGINE_KEEPALIVE_ENABLED, false))
    val manager = makeManager(backendService, mock[ManagedChannel])
    val handle = SessionHandle(java.util.UUID.randomUUID())
    val kyuubiSession = mock[KyuubiSessionImpl]
    when(backendService.openSession(any(), any(), any(), any(), any())).thenReturn(handle)
    when(kyuubiSessionManager.getSession(handle)).thenReturn(kyuubiSession)
    when(kyuubiSession.engineConnectUrl).thenReturn(Some("localhost:1"))
    when(kyuubiSession.client).thenReturn(client)

    manager.start()
    try {
      manager.getOrOpen("s1", "john")
      manager.checkActiveSessions()

      verify(client, never()).getInfo(any())
    } finally {
      manager.stop()
    }
  }

  test("engine keep alive: stops the chain when a ping hangs past the stuck threshold") {
    val backendService = mock[BackendService]
    val kyuubiSessionManager = mock[KyuubiSessionManager]
    when(backendService.sessionManager).thenReturn(kyuubiSessionManager)
    when(kyuubiSessionManager.getConf).thenReturn(KyuubiConf(loadSysDefault = false))
    val manager = makeManager(backendService, mock[ManagedChannel])
    val stuckHandle = SessionHandle(java.util.UUID.randomUUID())
    val healthyHandle = SessionHandle(java.util.UUID.randomUUID())
    val stuckSession = mock[KyuubiSessionImpl]
    val healthySession = mock[KyuubiSessionImpl]
    val stuckClient = mock[KyuubiSyncThriftClient]
    val healthyClient = mock[KyuubiSyncThriftClient]
    when(backendService.openSession(any(), any(), any(), any(), any()))
      .thenReturn(stuckHandle, healthyHandle)
    when(kyuubiSessionManager.getSession(stuckHandle)).thenReturn(stuckSession)
    when(kyuubiSessionManager.getSession(healthyHandle)).thenReturn(healthySession)
    when(stuckSession.engineConnectUrl).thenReturn(Some("localhost:1"))
    when(healthySession.engineConnectUrl).thenReturn(Some("localhost:1"))
    // A 3s idle timeout gives a 1.5s keep alive period in both sessions.
    when(stuckSession.sessionConf).thenReturn(
      KyuubiConf(loadSysDefault = false).set(SESSION_IDLE_TIMEOUT, 3000L))
    when(healthySession.sessionConf).thenReturn(
      KyuubiConf(loadSysDefault = false).set(SESSION_IDLE_TIMEOUT, 3000L))
    when(stuckSession.client).thenReturn(stuckClient)
    when(healthySession.client).thenReturn(healthyClient)
    val unblock = new CountDownLatch(1)
    doAnswer { _ =>
      unblock.await()
      null
    }.when(stuckClient).getInfo(any())

    manager.keepAliveStuckThresholdMs = 1500L
    manager.start()
    try {
      manager.getOrOpen("s-stuck", "john")
      manager.getOrOpen("s-healthy", "john")
      eventually {
        verify(stuckClient, times(1)).getInfo(any())
      }
      // A few periods later the stuck session crosses the threshold and its chain stops.
      Thread.sleep(6000)
      // The healthy session keeps pinging, so the machinery itself is alive.
      eventually {
        verify(healthyClient, atLeast(2)).getInfo(any())
      }
      // Let the hung ping finish, then wait out more periods: the dead chain must not
      // resurrect now that the ping is no longer in flight.
      unblock.countDown()
      Thread.sleep(4000)
      verify(stuckClient, times(1)).getInfo(any())
    } finally {
      // Release the latched ping even on failure, or stop() would wait on the worker.
      unblock.countDown()
      manager.stop()
      manager.keepAliveStuckThresholdMs = 60000L
    }
  }

  test("engineKeepAliveTick: a chain step dies with a closed or removed session") {
    val backendService = mock[BackendService]
    val manager = makeManager(backendService, mock[ManagedChannel])
    val handle = SessionHandle(java.util.UUID.randomUUID())
    val sessionMgr = mock[SessionManager]
    val kyuubiSession = mock[KyuubiSessionImpl]
    val client = mock[KyuubiSyncThriftClient]
    when(backendService.openSession(any(), any(), any(), any(), any())).thenReturn(handle)
    when(backendService.sessionManager).thenReturn(sessionMgr)
    when(sessionMgr.getSession(handle)).thenReturn(kyuubiSession)
    when(kyuubiSession.engineConnectUrl).thenReturn(Some("localhost:1"))
    when(kyuubiSession.client).thenReturn(client)

    // No manager.start(), so no chain runs on its own. Drive one step by hand.
    val session = manager.getOrOpen("s1", "john")
    // A closed backend session ends the chain even while the entry is still mapped.
    when(kyuubiSession.isClosed).thenReturn(true)
    manager.engineKeepAliveTick(session)
    verify(client, never()).getInfo(any())

    when(kyuubiSession.isClosed).thenReturn(false)
    manager.release("s1")
    manager.engineKeepAliveTick(session)
    verify(client, never()).getInfo(any())
  }

  test("start/stop: tolerated for a non-Kyuubi session manager") {
    val backendService = mock[BackendService]
    when(backendService.sessionManager).thenReturn(mock[SessionManager])
    val manager = makeManager(backendService, mock[ManagedChannel])

    manager.start()
    manager.stop()
  }

  test("start/stop: starts and stops the credential machinery for a Kyuubi session manager") {
    val backendService = mock[BackendService]
    val kyuubiSessionManager = mock[KyuubiSessionManager]
    when(backendService.sessionManager).thenReturn(kyuubiSessionManager)
    when(kyuubiSessionManager.getConf).thenReturn(KyuubiConf(loadSysDefault = false))
    val manager = makeManager(backendService, mock[ManagedChannel])

    manager.start()
    manager.start() // idempotent
    manager.stop()
    manager.stop() // idempotent
  }
}
