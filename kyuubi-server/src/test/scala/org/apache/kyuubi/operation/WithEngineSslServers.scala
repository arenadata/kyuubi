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

import java.nio.file.Path
import java.security.cert.X509Certificate
import java.sql.{Connection, SQLException}
import java.util.Properties
import javax.net.ssl.{SSLContext, SSLSocket, TrustManager, X509TrustManager}

import scala.concurrent.duration._

import org.apache.kyuubi.{KyuubiFunSuite, Utils}
import org.apache.kyuubi.KeyStoreTestUtils.storeTypeOf
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf._
import org.apache.kyuubi.ha.HighAvailabilityConf.{HA_ADDRESSES, HA_NAMESPACE, HA_ZK_AUTH_TYPE}
import org.apache.kyuubi.ha.client.AuthTypes
import org.apache.kyuubi.jdbc.KyuubiHiveDriver
import org.apache.kyuubi.server.KyuubiServer
import org.apache.kyuubi.zookeeper.{EmbeddedZookeeper, ZookeeperConf}

/**
 * In-process Kyuubi servers with engine TLS sharing one ZooKeeper and one engine namespace, for
 * suites that start servers with different key and trust stores against the same engines.
 * Engines run in local mode, one per subdomain of the session user, and stay up for the whole
 * suite, so that a test case can reach the engines of the earlier ones.
 */
trait WithEngineSslServers extends KyuubiFunSuite {
  import KyuubiOperationWithEngineSslSuite._

  /** The engine namespace, unique to the suite. */
  protected def namespace: String

  private var zkServer: EmbeddedZookeeper = _
  private var servers = Seq.empty[KyuubiServer]

  /** An engine as it registered itself in service discovery. */
  case class Engine(refId: String, host: String, port: Int)

  override def beforeAll(): Unit = {
    zkServer = new EmbeddedZookeeper()
    zkServer.initialize(KyuubiConf()
      .set(ZookeeperConf.ZK_CLIENT_PORT, 0)
      .set(ZookeeperConf.ZK_DATA_DIR, Utils.createTempDir().toString))
    zkServer.start()
    super.beforeAll()
  }

  override def afterAll(): Unit = {
    try {
      servers.foreach(stopServer)
      servers = Nil
      if (zkServer != null) {
        zkServer.stop()
        zkServer = null
      }
    } finally {
      super.afterAll()
    }
  }

  /**
   * Server settings with engine TLS on, forwarding `keyStore` to engines and verifying them
   * with `trustStore`. Passwords are not part of them.
   */
  protected def engineSslSettings(keyStore: Path, trustStore: Path): Map[String, String] = Map(
    ENGINE_SSL_ENABLED.key -> "true",
    ENGINE_SSL_KEYSTORE_PATH.key -> keyStore.toString,
    ENGINE_SSL_KEYSTORE_TYPE.key -> storeTypeOf(keyStore),
    ENGINE_SSL_TRUSTSTORE_PATH.key -> trustStore.toString,
    ENGINE_SSL_TRUSTSTORE_TYPE.key -> storeTypeOf(trustStore))

  /**
   * Start a Kyuubi server with the given settings on top of the shared ones.
   *
   * @param maxAttempts 0 to give up at the first engine that fails to start or to connect
   */
  protected def startServer(
      name: String,
      settings: Map[String, String],
      maxAttempts: Int = 0): KyuubiServer = {
    val conf = KyuubiConf()
      .set(SERVER_NAME, name)
      .set(FRONTEND_PROTOCOLS, Seq(FrontendProtocols.THRIFT_BINARY.toString))
      .set(FRONTEND_THRIFT_BINARY_BIND_PORT, 0)
      .set(FRONTEND_REST_BIND_PORT, 0)
      .set(FRONTEND_MYSQL_BIND_PORT, 0)
      .set(HA_ADDRESSES, zkServer.getConnectString)
      .set(HA_ZK_AUTH_TYPE, AuthTypes.NONE.toString)
      .set(HA_NAMESPACE, namespace)
      .set(ENGINE_SHARE_LEVEL, "USER")
      .set(SESSION_ENGINE_LAUNCH_ASYNC, false)
      .set(ENGINE_OPEN_MAX_ATTEMPTS, maxAttempts)
      .set(ENGINE_OPEN_RETRY_WAIT, 1000L)
      .set(ENGINE_CHECK_INTERVAL, 1000L)
      // the engines of the first test cases serve the later ones
      .set(ENGINE_IDLE_TIMEOUT, 30.minutes.toMillis)
      // engines register their address, which every test certificate covers
      .set(FRONTEND_CONNECTION_URL_USE_HOSTNAME, false)
      // every password lookup goes to the credential store, so that a changed value is seen
      .set(HADOOP_CREDENTIAL_CACHE_TTL, 0L)
      .set("kyuubi.metrics.enabled", "false")
      .set("kyuubi.ha.zookeeper.connection.retry.policy", "ONE_TIME")
      .set("spark.ui.enabled", "false")
      .set("spark.sql.catalogImplementation", "in-memory")
    settings.foreach { case (k, v) => conf.set(k, v) }
    val server = KyuubiServer.startServer(conf)
    servers :+= server
    server
  }

  protected def stopServer(server: KyuubiServer): Unit = {
    sessionsOf(server).foreach { session =>
      Utils.tryLogNonFatalError(server.backendService.sessionManager.closeSession(session.handle))
    }
    Utils.tryLogNonFatalError(server.stop())
    servers = servers.filterNot(_ eq server)
  }

  protected def withServer[T](
      name: String,
      settings: Map[String, String],
      maxAttempts: Int = 0)(f: KyuubiServer => T): T = {
    val server = startServer(name, settings, maxAttempts)
    try f(server)
    finally stopServer(server)
  }

  private def connect(server: KyuubiServer, subdomain: String): Connection = {
    val info = new Properties()
    info.setProperty("user", Utils.currentUser)
    info.setProperty("password", "anonymous")
    new KyuubiHiveDriver().connect(
      s"jdbc:hive2://${server.frontendServices.head.connectionUrl}/;" +
        s"#${ENGINE_SHARE_LEVEL_SUBDOMAIN.key}=$subdomain",
      info)
  }

  /** Run a query through the server on the engine of `subdomain` and return that engine. */
  protected def engineThrough(server: KyuubiServer, subdomain: String): Engine = {
    val connection = connect(server, subdomain)
    try {
      val rs = connection.createStatement().executeQuery("SELECT 1")
      assert(rs.next())
      assert(rs.getInt(1) === 1)
      val session = sessionsOf(server).find(_.engine.engineSpace.endsWith(s"/$subdomain"))
        .getOrElse(fail(s"no session on the engine of $subdomain"))
      val node = session.getEngineNode.getOrElse(fail("the engine is not registered"))
      Engine(node.engineRefId.getOrElse(fail(s"no engine ref id in $node")), node.host, node.port)
    } finally {
      connection.close()
    }
  }

  /**
   * The messages the client gets when the server cannot open the engine of `subdomain`,
   * whether the engine failed to start or the server refused its certificate.
   */
  protected def failureThrough(server: KyuubiServer, subdomain: String): String = {
    val e = intercept[SQLException](connect(server, subdomain).close())
    causes(e).flatMap(t => Option(t.getMessage)).mkString("\n")
  }

  /** The chain an engine serves, read without verifying it. */
  protected def servedChain(engine: Engine): Seq[X509Certificate] = {
    val trustAll = new X509TrustManager {
      override def checkClientTrusted(chain: Array[X509Certificate], authType: String): Unit = {}
      override def checkServerTrusted(chain: Array[X509Certificate], authType: String): Unit = {}
      override def getAcceptedIssuers: Array[X509Certificate] = Array.empty
    }
    val context = SSLContext.getInstance("TLS")
    context.init(null, Array[TrustManager](trustAll), null)
    val socket = context.getSocketFactory.createSocket(engine.host, engine.port)
      .asInstanceOf[SSLSocket]
    try {
      socket.setSoTimeout(TIMEOUT_MS)
      socket.startHandshake()
      socket.getSession.getPeerCertificates.toSeq.map(_.asInstanceOf[X509Certificate])
    } finally {
      socket.close()
    }
  }

  protected def servedSerial(engine: Engine): BigInt =
    BigInt(servedChain(engine).head.getSerialNumber)
}
