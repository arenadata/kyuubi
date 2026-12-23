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

package org.apache.kyuubi.operation

import org.apache.spark.sql.SparkSession

import org.apache.kyuubi.WithSparkConnectServer
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf._
import org.apache.kyuubi.session.{KyuubiSessionManager, Session}

/**
 * End-to-end coverage of the Spark Connect session lifecycle: per-request access,
 * launch-operation release and transparent reopen of an idle-closed session. Credential
 * pushes are validated manually against a kerberized HMS.
 */
class KyuubiSparkConnectSessionLifecycleSuite extends WithSparkConnectServer {

  override protected val conf: KyuubiConf = KyuubiConf()
    .set(ENGINE_SHARE_LEVEL, "server")
    .set(SESSION_IDLE_TIMEOUT, 4000L)
    // the conf validator requires a check interval strictly above 3s
    .set(SESSION_CHECK_INTERVAL, 3500L)
    // keep the shared engine alive across the idle windows under test
    .set(ENGINE_IDLE_TIMEOUT, 900000L)

  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession.builder()
      .remote(s"sc://$connectUrl")
      .getOrCreate()
  }

  override def afterAll(): Unit = {
    if (spark != null) spark.stop()
    super.afterAll()
  }

  private def backendSessions: Iterable[Session] = {
    val sessionManager = server.frontendServices.head.be.sessionManager
      .asInstanceOf[KyuubiSessionManager]
    sessionManager.allSessions()
  }

  test("Connect requests keep the backend session alive") {
    // Gaps stay below the idle timeout, so the session must survive on touches alone. A
    // reopen would mask a broken touch, so assert the SAME session survived.
    assert(spark.sql("SELECT 1").collect().length === 1)
    val originalHandles = backendSessions.map(_.handle.toString).toSet
    assert(originalHandles.nonEmpty, "no backend session for the first request")
    for (_ <- 1 to 4) {
      assert(spark.sql("SELECT 1").collect().length === 1)
      Thread.sleep(3000)
    }
    val survivingHandles = backendSessions.map(_.handle.toString).toSet
    assert(
      originalHandles.diff(survivingHandles).isEmpty,
      s"backend session(s) $originalHandles were closed although Connect requests kept " +
        s"arriving; surviving: $survivingHandles")
  }

  test("a backend session closed by the idle timeout is transparently reopened") {
    assert(spark.sql("SELECT 1").collect().length === 1)
    assert(backendSessions.nonEmpty)

    // The launch operation no longer pins the idle clock, so the session must be closed now.
    Thread.sleep(9000)
    assert(backendSessions.isEmpty, "backend session was not closed after the idle timeout")

    // The next request reopens a fresh backend session against the same engine.
    assert(spark.sql("SELECT 1").collect().length === 1)
    assert(backendSessions.nonEmpty)
  }
}
