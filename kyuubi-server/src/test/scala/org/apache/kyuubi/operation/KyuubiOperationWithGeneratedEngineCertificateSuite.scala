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

import java.util.UUID
import java.util.concurrent.TimeUnit

import io.grpc.{ManagedChannelBuilder, Status, StatusRuntimeException}
import org.apache.spark.sql.SparkSession

import org.apache.kyuubi.WithSparkConnectServer
import org.apache.kyuubi.client.KyuubiSyncThriftClient
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf._
import org.apache.kyuubi.session.KyuubiSessionImpl
import org.apache.kyuubi.shaded.spark.connect.proto.{ConfigRequest, SparkConnectServiceGrpc}
import org.apache.kyuubi.shaded.thrift.transport.TTransportException
import org.apache.kyuubi.util.EngineSslUtils

/** Engine TLS without a key store: each engine creates its certificate. */
class KyuubiOperationWithGeneratedEngineCertificateSuite extends WithSparkConnectServer
  with HiveJDBCTestHelper {

  override protected val frontendProtocols =
    Seq(FrontendProtocols.SPARK_CONNECT, FrontendProtocols.THRIFT_BINARY)

  override protected val conf: KyuubiConf = KyuubiConf().set(ENGINE_SSL_ENABLED, true)

  override protected def jdbcUrl: String =
    s"jdbc:hive2://${server.frontendServices.last.connectionUrl}/;"

  private def lastSession: KyuubiSessionImpl =
    server.backendService.sessionManager.allSessions().maxBy(_.createTime)
      .asInstanceOf[KyuubiSessionImpl]

  // runs a query on the engine of the subdomain and returns whether the engine serves TLS with
  // the certificate it created
  private def engineServesTls(subdomain: String, sessionConf: (String, String)*): Boolean =
    withSessionConf()(Map.empty)(
      Map(ENGINE_SHARE_LEVEL_SUBDOMAIN.key -> subdomain) ++ sessionConf) {
      var servesTls = false
      withJdbcStatement() { statement =>
        assert(statement.executeQuery("SELECT 1").next())
        servesTls = lastSession.engineSslClientContext
          .exists(_.trustSource == EngineSslUtils.FINGERPRINT_TRUST_SOURCE)
      }
      servesTls
    }

  test("the engine serves Thrift over TLS only") {
    withJdbcStatement() { statement =>
      // a result of several fetches, each larger than a TLS record
      statement.setFetchSize(1000)
      val rs = statement.executeQuery("SELECT repeat('x', 1024) FROM range(0, 5000)")
      assert(Iterator.continually(rs.next()).takeWhile(identity).size === 5000)

      val (host, port) = lastSession.client.hostPort
      intercept[TTransportException] {
        KyuubiSyncThriftClient.createClient(user, password, host, port, conf, None)
      }
    }
  }

  test("the engine serves Spark Connect over TLS only") {
    val spark = SparkSession.builder().remote(s"sc://$connectUrl").getOrCreate()
    try {
      assert(spark.sql("SELECT 1").collect().head.getInt(0) === 1)

      val channel =
        ManagedChannelBuilder.forTarget(lastSession.engineConnectUrl.get).usePlaintext().build()
      try {
        val e = intercept[StatusRuntimeException] {
          SparkConnectServiceGrpc.newBlockingStub(channel)
            .withDeadlineAfter(1, TimeUnit.MINUTES)
            .config(ConfigRequest.newBuilder().setSessionId(UUID.randomUUID().toString).build())
        }
        assert(e.getStatus.getCode === Status.Code.UNAVAILABLE)
      } finally {
        channel.shutdownNow()
      }
    } finally {
      spark.stop()
    }
  }

  test("an engine launched before TLS was enabled is replaced") {
    conf.set(ENGINE_SSL_ENABLED, false)
    try assert(!engineServesTls("replaced"))
    finally conf.set(ENGINE_SSL_ENABLED, true)
    assert(engineServesTls("replaced"))
  }

  test("a client cannot turn TLS off") {
    withSessionConf()(Map.empty)(Map(ENGINE_SSL_ENABLED.key -> "false")) {
      val e = assertJDBCConnectionFail()
      val messages = Iterator.iterate(e: Throwable)(_.getCause).takeWhile(_ != null)
        .flatMap(t => Option(t.getMessage))
      assert(messages.exists(_.contains(s"${ENGINE_SSL_ENABLED.key} is a restrict")), e)
    }
  }
}
