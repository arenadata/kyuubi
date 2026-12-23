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

package org.apache.kyuubi.engine.trino.session

import java.io.{File, FileOutputStream}
import java.security.KeyStore
import java.security.cert.{CertificateFactory, X509Certificate}

import org.apache.kyuubi.{KyuubiFunSuite, KyuubiSQLException, Utils}
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf._
import org.apache.kyuubi.shaded.hive.service.rpc.thrift.TProtocolVersion

class TrinoSessionImplSuite extends KyuubiFunSuite {

  private val truststorePassword = "changeit"

  private def httpsConf: KyuubiConf = KyuubiConf(loadSysDefault = false)
    .set(ENGINE_TRINO_CONNECTION_URL, "https://localhost:8443")
    .set(ENGINE_TRINO_CONNECTION_CATALOG, "memory")

  private def loadTestCertificate(): X509Certificate = {
    val input = getClass.getResourceAsStream("/trino-test-ca.pem")
    try {
      CertificateFactory.getInstance("X.509")
        .generateCertificate(input)
        .asInstanceOf[X509Certificate]
    } finally {
      input.close()
    }
  }

  private def createTrustStore(): (File, X509Certificate) = {
    val certificate = loadTestCertificate()
    val keyStore = KeyStore.getInstance("JKS")
    keyStore.load(null, null)
    keyStore.setCertificateEntry("trino-test-ca", certificate)

    val truststore = new File(Utils.createTempDir().toFile, "truststore.jks")
    val output = new FileOutputStream(truststore)
    try {
      keyStore.store(output, truststorePassword.toCharArray)
    } finally {
      output.close()
    }
    (truststore, certificate)
  }

  private def withSession(conf: KyuubiConf)(f: TrinoSessionImpl => Unit): Unit = {
    val sessionManager = new TrinoSessionManager
    sessionManager.initialize(conf)
    try {
      val sessionHandle = sessionManager.openSession(
        TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V10,
        "user",
        "",
        "127.0.0.1",
        Map.empty)
      try {
        f(sessionManager.getSession(sessionHandle).asInstanceOf[TrinoSessionImpl])
      } finally {
        sessionManager.closeSession(sessionHandle)
      }
    } finally {
      sessionManager.stop()
    }
  }

  private def acceptedIssuers(session: TrinoSessionImpl): Array[X509Certificate] =
    session.trinoContext.httpClient.x509TrustManager().getAcceptedIssuers

  test("HTTPS uses an explicit JKS truststore") {
    val (truststore, certificate) = createTrustStore()
    val conf = httpsConf
      .set(ENGINE_TRINO_CONNECTION_TRUSTSTORE_PATH, truststore.getAbsolutePath)
      .set(ENGINE_TRINO_CONNECTION_TRUSTSTORE_PASSWORD, truststorePassword)
      .set(ENGINE_TRINO_CONNECTION_TRUSTSTORE_TYPE, "JKS")
    withSession(conf) { session =>
      assert(acceptedIssuers(session).toSeq === Seq(certificate))
    }
  }

  test("HTTPS uses an explicit PEM truststore") {
    val truststore = new File(getClass.getResource("/trino-test-ca.pem").toURI)
    val certificate = loadTestCertificate()
    val conf = httpsConf.set(ENGINE_TRINO_CONNECTION_TRUSTSTORE_PATH, truststore.getAbsolutePath)
    withSession(conf) { session =>
      assert(acceptedIssuers(session).toSeq === Seq(certificate))
    }
  }

  test("HTTPS rejects a missing explicit truststore") {
    val missing = Utils.createTempDir().resolve("missing.jks").toString
    val conf = httpsConf
      .set(ENGINE_TRINO_CONNECTION_TRUSTSTORE_PATH, missing)
      .set(ENGINE_TRINO_CONNECTION_TRUSTSTORE_PASSWORD, truststorePassword)
      .set(ENGINE_TRINO_CONNECTION_TRUSTSTORE_TYPE, "JKS")
    val e = intercept[KyuubiSQLException] {
      withSession(conf) { _ => () }
    }
    assert(e.getMessage.contains("missing.jks"))
  }
}
