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

package org.apache.kyuubi.engine.spark

import java.io.IOException
import java.util.UUID
import javax.net.ssl.SSLSocket

import scala.concurrent.duration._
import scala.reflect.ClassTag

import org.apache.kyuubi.{BoundedCall, KyuubiFunSuite}
import org.apache.kyuubi.KeyStoreTestUtils._
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf._
import org.apache.kyuubi.config.KyuubiReservedKeys.{KYUUBI_ENGINE_CERTIFICATE_FINGERPRINT, KYUUBI_ENGINE_CONNECT_URL, KYUUBI_ENGINE_TRANSPORT_SSL}
import org.apache.kyuubi.service.TBinaryFrontendService
import org.apache.kyuubi.service.authentication.EngineCertificate
import org.apache.kyuubi.shaded.hive.service.rpc.thrift.TCloseSessionReq
import org.apache.kyuubi.shaded.thrift.transport.TTransportException
import org.apache.kyuubi.util.EngineSslUtils

class SparkEngineSslMisconfigSuite extends KyuubiFunSuite {
  import SparkEngineSslSuite._

  private val passwordKey = ENGINE_SSL_KEYSTORE_PASSWORD.key

  override def afterAll(): Unit = {
    // the createSpark failures leave engine TLS on in the configuration shared by the JVM
    try SparkSQLEngine.setupConf()
    finally super.afterAll()
  }

  // an in-JVM engine with its own settings, started and stopped by each test
  private class Engine(settings: Map[String, String]) extends WithSparkSQLEngine {
    // the test certificates cover localhost, also when the suite runs outside Maven
    override def withKyuubiConf: Map[String, String] =
      settings + (FRONTEND_THRIFT_BINARY_BIND_HOST.key -> "localhost")
    def get: SparkSQLEngine = engine
  }

  private def withEngine(settings: Map[String, String])(f: SparkSQLEngine => Unit): Unit = {
    val harness = new Engine(settings)
    try {
      harness.startSparkEngine()
      f(harness.get)
    } finally {
      harness.stopSparkEngine()
    }
  }

  // setupConf and createSpark as SparkSQLEngine.main runs them, expecting createSpark to fail
  private def createSparkFailure[E <: Exception: ClassTag](
      settings: Map[String, String])(afterSetup: => Unit = ()): E = {
    var failure: Option[E] = None
    withSystemProperty(settings) {
      SparkSQLEngine.setupConf()
      afterSetup
      failure = Some(intercept[E](SparkSQLEngine.createSpark()))
    }
    assert(SparkSQLEngine.engineSslMaterial.isEmpty)
    failure.get
  }

  test("without a key store, the engine serves a certificate it created on both channels") {
    val settings = Map(
      ENGINE_SSL_ENABLED.key -> "true",
      FRONTEND_PROTOCOLS.key -> "THRIFT_BINARY,SPARK_CONNECT")
    withEngine(settings) { engine =>
      val frontend = engine.frontendServices.head.asInstanceOf[TBinaryFrontendService]
      assert(frontend.engineSslEnabled)
      assert(frontend.attributes.get(KYUUBI_ENGINE_TRANSPORT_SSL) === Some("true"))
      val fingerprint = frontend.attributes.get(KYUUBI_ENGINE_CERTIFICATE_FINGERPRINT)
      assert(fingerprint.isDefined)

      val serverConf = KyuubiConf(false)
      val trusting = EngineSslUtils.fingerprintClientContext(serverConf, fingerprint.get)
      val other =
        EngineSslUtils.fingerprintClientContext(
          serverConf,
          EngineCertificate.generate().fingerprint)
      Seq(frontend.connectionUrl, engine.connectUrl.get).foreach { url =>
        EngineSslUtils.openClientSocket(trusting, hostOf(url), portOf(url), 30000, 30000, 1024)
          .close()
        val e = intercept[TTransportException] {
          EngineSslUtils.openClientSocket(other, hostOf(url), portOf(url), 30000, 30000, 1024)
        }
        assert(e.getMessage.contains("not the one the engine published"))
      }
    }
  }

  test("an unresolvable key store password names the alias and the engine side setting") {
    val e = createSparkFailure[IllegalArgumentException](Map(
      ENGINE_SSL_ENABLED.key -> "true",
      ENGINE_SSL_KEYSTORE_PATH.key -> goodKeyStore.toString,
      ENGINE_SSL_KEYSTORE_TYPE.key -> storeTypeOf(goodKeyStore)))()
    assert(e.getMessage.contains(s"$passwordKey not configured"))
    assert(e.getMessage.contains("credential provider alias"))
    assert(e.getMessage.contains(s"spark.$passwordKey"))
  }

  test("a wrong key store password names the key and never the value") {
    val wrong = s"wrong-${UUID.randomUUID()}"
    val e = createSparkFailure[IllegalArgumentException](Map(
      ENGINE_SSL_ENABLED.key -> "true",
      ENGINE_SSL_KEYSTORE_PATH.key -> goodKeyStore.toString,
      ENGINE_SSL_KEYSTORE_TYPE.key -> storeTypeOf(goodKeyStore),
      s"spark.$passwordKey" -> wrong)) {
      // taken out of the configuration and the system properties before the key store is read
      assert(SparkSQLEngine.kyuubiConf.getOption(passwordKey).isEmpty)
      assert(!SparkSQLEngine.kyuubiConf.getAll.values.exists(_.contains(wrong)))
      assert(System.getProperty(s"spark.$passwordKey") === null)
      assert(System.getProperty(passwordKey) === null)
    }
    assert(e.getMessage.contains(passwordKey))
    assert(e.getMessage.contains(goodKeyStore.toString))
    assert(!causes(e).exists(t => String.valueOf(t.getMessage).contains(wrong)))
  }

  test("listeners never fall back to plaintext when the key material was not loaded") {
    val previous = SparkSQLEngine.engineSslMaterial
    SparkSQLEngine.engineSslMaterial = None
    try {
      val enabled = KyuubiConf(false).set(ENGINE_SSL_ENABLED, true)
      val e = intercept[IllegalStateException](SparkSQLEngine.engineSslMaterialFor(enabled))
      assert(e.getMessage.contains(ENGINE_SSL_ENABLED.key))
      assert(SparkSQLEngine.engineSslMaterialFor(KyuubiConf(false)).isEmpty)
    } finally {
      SparkSQLEngine.engineSslMaterial = previous
    }
  }

  test("with TLS and without Spark Connect, only the Thrift frontend serves TLS") {
    val settings = engineSslConf() ++ Map(FRONTEND_PROTOCOLS.key -> "THRIFT_BINARY")
    withEngine(settings) { engine =>
      val frontend = engine.frontendServices.head.asInstanceOf[TBinaryFrontendService]
      val url = frontend.connectionUrl
      assert(frontend.engineSslEnabled)
      assert(frontend.attributes.get(KYUUBI_ENGINE_TRANSPORT_SSL) === Some("true"))
      assert(engine.connectUrl.isEmpty)

      withTlsThriftClient(url, "anonymous") { client =>
        val resp = openSession(client, "anonymous")
        assert(!resp.getConfiguration.containsKey(KYUUBI_ENGINE_CONNECT_URL))
        client.CloseSession(new TCloseSessionReq(resp.getSessionHandle))
      }
      BoundedCall.within(2.minutes) {
        intercept[TTransportException] {
          withPlainThriftClient(url, "anonymous")(openSession(_, "anonymous"))
        }
      }
    }
  }

  test("the Thrift listener serves only the protocols and cipher suites of the policy") {
    val cipherSuite = "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"
    val settings = engineSslConf() ++ Map(
      FRONTEND_PROTOCOLS.key -> "THRIFT_BINARY",
      ENGINE_SSL_DISALLOWED_PROTOCOLS.key -> "SSLv2,SSLv3,TLSv1,TLSv1.1,TLSv1.3",
      ENGINE_SSL_INCLUDE_CIPHER_SUITES.key -> cipherSuite)
    withEngine(settings) { engine =>
      Seq(engine.frontendServices.head.connectionUrl).foreach { url =>
        handshake(url, "TLSv1.2", Some(cipherSuite))
        intercept[IOException](handshake(url, "TLSv1.3", None))
        intercept[IOException] {
          handshake(url, "TLSv1.2", Some("TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384"))
        }
      }
    }
  }

  // a TLS handshake with only the given protocol and cipher suite enabled on the client
  private def handshake(url: String, protocol: String, cipherSuite: Option[String]): Unit = {
    val socket = clientContext.socketFactory.createSocket(hostOf(url), portOf(url))
      .asInstanceOf[SSLSocket]
    try {
      socket.setSoTimeout(30000)
      socket.setEnabledProtocols(Array(protocol))
      cipherSuite.foreach(suite => socket.setEnabledCipherSuites(Array(suite)))
      socket.startHandshake()
    } finally {
      socket.close()
    }
  }
}
