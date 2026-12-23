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

import org.apache.kyuubi.KyuubiFunSuite
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.shaded.hive.service.rpc.thrift.TProtocolVersion

/**
 * Tests the access hooks [[AbstractSession]] provides for frontends without operations,
 * such as the Spark Connect proxy.
 */
class AbstractSessionSuite extends KyuubiFunSuite {

  private val sessionManager = new NoopSessionManager
  sessionManager.initialize(KyuubiConf(loadSysDefault = false))

  override def afterAll(): Unit = {
    Try(sessionManager.stop())
    super.afterAll()
  }

  private def newSession(): NoopSessionImpl = new NoopSessionImpl(
    TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V10,
    "john",
    "",
    "localhost",
    Map.empty,
    sessionManager)

  test("touchAccess refreshes lastAccessTime without churning the idle clock") {
    val session = newSession()
    val beforeAccess = session.lastAccessTime
    val beforeIdle = session.lastIdleTime
    Thread.sleep(5)
    session.touchAccess()
    assert(session.lastAccessTime > beforeAccess)
    // The idle base stays alone: a checker racing with touches cannot read a stale base
    // followed by a zeroed one, and getNoOperationTime keeps measuring from the last mark.
    assert(session.lastIdleTime === beforeIdle)
  }

  test("acquireAccess holds the session against the idle-timeout checker") {
    val session = newSession()
    session.acquireAccess()
    // lastIdleTime is pinned to 0 while held, so the checker cannot close the session.
    assert(session.getNoOperationTime === 0L)
    Thread.sleep(5)
    assert(session.getNoOperationTime === 0L)
  }

  test("touchAccess during a hold does not restore the idle time") {
    val session = newSession()
    val beforeAccess = session.lastAccessTime
    session.acquireAccess()
    Thread.sleep(5)
    session.touchAccess()
    assert(session.lastAccessTime > beforeAccess)
    // The concurrent touch must not let the idle clock start while the hold is active.
    // Asserting the stamp itself is deterministic, a delta read can pass on the same ms.
    assert(session.lastIdleTime === 0L)
    assert(session.getNoOperationTime === 0L)
    session.releaseAccess()
    assert(session.lastIdleTime > 0L)
    assert(session.getNoOperationTime < 500)
  }

  test("holds nest and release in any order") {
    val session = newSession()
    session.acquireAccess()
    session.acquireAccess()
    session.releaseAccess()
    // One hold left: still pinned, the idle stamp stays cleared.
    assert(session.getNoOperationTime === 0L)
    assert(session.lastIdleTime === 0L)
    session.releaseAccess()
    // The final release restarts the idle clock.
    assert(session.lastIdleTime > 0L)
    assert(session.getNoOperationTime < 500)
    // An ordinary operation-scoped acquire/release must keep the restarted clock running.
    session.callWithAcquireRelease()
    assert(session.lastIdleTime > 0L)
    // An unmatched release never drives the hold count negative.
    session.releaseAccess()
    assert(session.lastIdleTime > 0L)
    assert(session.getNoOperationTime < 500)
  }

  test("releaseAccess refreshes lastAccessTime too") {
    val session = newSession()
    val beforeAccess = session.lastAccessTime
    session.acquireAccess()
    Thread.sleep(5)
    session.releaseAccess()
    assert(session.lastAccessTime > beforeAccess)
  }
}
