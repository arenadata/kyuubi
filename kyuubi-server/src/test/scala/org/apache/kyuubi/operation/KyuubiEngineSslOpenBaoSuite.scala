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

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, StandardCopyOption}
import java.security.cert.X509Certificate
import java.time.Duration
import java.util.UUID
import java.util.function.Consumer

import scala.util.control.NonFatal

import com.github.dockerjava.api.command.CreateContainerCmd
import org.apache.hadoop.security.alias.CredentialProviderFactory
import org.scalatest.time.SpanSugar._
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName

import org.apache.kyuubi.{IssuedCertificate, OpenBaoClient, OpenBaoTestUtils, Utils}
import org.apache.kyuubi.KeyStoreTestUtils._
import org.apache.kyuubi.config.KyuubiConf._
import org.apache.kyuubi.server.KyuubiServer

/**
 * The life cycle of engine certificates managed by OpenBao, as in production: the OpenBao PKI
 * issues host certificates from an intermediate CA, the key store an engine host gets is
 * replaced in place on every reissue, and the Kyuubi servers trust the root CA only, with the
 * trust store password kept in OpenBao KV and read through a `vault://` credential provider.
 *
 * Kyuubi never calls the PKI: what is checked is how servers and engines react to what OpenBao
 * hands out, i.e. reissued, expired, misnamed certificates and a new root CA. Engines run in
 * local mode and share one engine space per subdomain, so that each test case starts the
 * engines it needs while the earlier ones keep running.
 *
 * It needs Docker.
 */
class KyuubiEngineSslOpenBaoSuite extends WithEngineSslServers {
  import KyuubiOperationWithEngineSslSuite._

  override protected val namespace = "kyuubi_engine_ssl_openbao"
  private val rootToken = s"root-${UUID.randomUUID()}"
  private val rootMount = "pki_root"
  private val intermediateMount = "pki_engines"
  private val newRootMount = "pki_root_2026"
  private val role = "engine-host"
  private val kvMount = "kv"
  private val kvPath = "kyuubi"
  private val trustStorePasswordSecret = s"$kvPath/${ENGINE_SSL_TRUSTSTORE_PASSWORD.key}"

  private lazy val dir: Path = Utils.createTempDir("engine-ssl-openbao")
  // the path every engine is told to load, replaced in place on every reissue
  private lazy val engineKeyStore: Path = dir.resolve("engine.p12")
  private val keyStorePassword = s"engine-key-store-${UUID.randomUUID()}"
  private var trustStorePassword = s"engine-trust-store-${UUID.randomUUID()}"

  private var openBao: OpenBaoContainer = _
  private var bao: OpenBaoClient = _
  private var openBaoAddress: String = _
  private var openBaoTrustStore: Path = _
  private var serverToken: String = _
  private var rootCa: X509Certificate = _
  private var newRootCa: X509Certificate = _

  // the engine of subdomain "first", started in the first test case and kept running
  private var firstCertificate: IssuedCertificate = _

  private lazy val engineCredentialProviderPath =
    createCredentialProvider(dir, ENGINE_SSL_KEYSTORE_PASSWORD.key -> keyStorePassword)

  override def beforeAll(): Unit = {
    try {
      startOpenBao()
      setUpOpenBao()
    } catch {
      case NonFatal(e) =>
        stopOpenBao()
        throw e
    }
    super.beforeAll()
  }

  override def afterAll(): Unit = {
    try super.afterAll()
    finally stopOpenBao()
  }

  private def stopOpenBao(): Unit = {
    if (openBao != null) {
      Utils.tryLogNonFatalError(openBao.stop())
      openBao = null
    }
  }

  private def startOpenBao(): Unit = {
    openBao = new OpenBaoContainer(DockerImageName.parse(OpenBaoTestUtils.IMAGE))
      .withCreateContainerCmdModifier(new Consumer[CreateContainerCmd] {
        override def accept(cmd: CreateContainerCmd): Unit = cmd.withEntrypoint("sh")
      })
      .withCommand(OpenBaoTestUtils.devServerCommand(rootToken): _*)
      .withExposedPorts(Integer.valueOf(OpenBaoTestUtils.PORT))
      .waitingFor(Wait.forLogMessage(OpenBaoTestUtils.READY_LOG_REGEX, 1)
        .withStartupTimeout(Duration.ofMinutes(2)))
    openBao.start()
    val caPem = dir.resolve("openbao-ca.pem")
    openBao.copyFileFromContainer(OpenBaoTestUtils.DEV_TLS_CA, caPem.toString)
    // the dev listener certificate covers localhost, not the address Docker may publish on
    openBaoAddress =
      s"https://localhost:${openBao.getMappedPort(OpenBaoTestUtils.PORT)}"
    // the Vault credential provider loads a JKS trust store by default
    openBaoTrustStore = writeTrustStore(
      dir,
      OpenBaoTestUtils.parseCertificates(
        new String(Files.readAllBytes(caPem), StandardCharsets.US_ASCII)),
      storeType = "JKS")
    bao = new OpenBaoClient(openBaoAddress, rootToken, Some(caPem))
  }

  /** The PKI, KV store and server token an operator would set up. */
  private def setUpOpenBao(): Unit = {
    bao.enableSecretsEngine(rootMount, "pki")
    rootCa = bao.generateRootCa(rootMount, "Kyuubi Test Root CA")
    bao.enableSecretsEngine(intermediateMount, "pki")
    bao.generateIntermediateCa(intermediateMount, rootMount, "Kyuubi Test Engine CA")
    bao.createServerRole(intermediateMount, role)

    bao.enableSecretsEngine(kvMount, "kv", version = Some(2))
    bao.putSecret(kvMount, trustStorePasswordSecret, Map("value" -> trustStorePassword))
    // the Kyuubi servers may only read their own secrets
    bao.writePolicy(
      "kyuubi-server",
      s"""path "$kvMount/data/$kvPath/*" { capabilities = ["read"] }
         |path "$kvMount/metadata/$kvPath/*" { capabilities = ["read", "list"] }
         |""".stripMargin)
    serverToken = bao.createToken(Seq("kyuubi-server"))
  }

  /** Issue a certificate for the hosts engines register as, from the intermediate CA. */
  private def issue(
      mount: String = intermediateMount,
      sans: Seq[String] = defaultSans,
      ttl: String = "24h"): IssuedCertificate =
    bao.issue(mount, role, "kyuubi-engine", sans, ttl)

  /**
   * Replace the engine key store with one holding `certificate`, the way a deployment agent
   * does on every reissue: a new file moved over the old one.
   */
  private def install(certificate: IssuedCertificate): Unit = {
    val written = certificate.writeKeyStore(dir, password = keyStorePassword)
    Files.move(
      written,
      engineKeyStore,
      StandardCopyOption.REPLACE_EXISTING,
      StandardCopyOption.ATOMIC_MOVE)
  }

  /** A trust store with the given CA certificates, protected by the password kept in KV. */
  private def trustStoreOf(certificates: X509Certificate*): Path =
    writeTrustStore(dir, certificates, password = trustStorePassword)

  /** Server settings verifying engines with `trustStore`, whose password is in OpenBao KV. */
  private def settings(trustStore: Path): Map[String, String] =
    engineSslSettings(engineKeyStore, trustStore) ++ Map(
      // the server reads the trust store password from OpenBao KV
      CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH ->
        s"vault://${openBaoAddress.stripPrefix("https://")}/$kvMount/$kvPath",
      "hadoop.security.credential.vault.ssl.truststore.location" -> openBaoTrustStore.toString,
      "hadoop.security.credential.vault.ssl.truststore.password" -> passwordOf(openBaoTrustStore),
      "hadoop.security.credential.vault.ssl.truststore.type" -> "JKS",
      "hadoop.security.credential.vault.cache.enabled" -> "false",
      // Test only: the token of an in-process server can only come from its configuration,
      // which Kyuubi forwards to engines. Deployments use a systemd credential or VAULT_TOKEN.
      "hadoop.security.credential.vault.token" -> serverToken,
      // the engines read the key store password from their own credential store, so the
      // vault:// provider of the server is not forwarded to them
      s"spark.hadoop.${CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH}" ->
        engineCredentialProviderPath)

  private def startServer(name: String, trustStore: Path): KyuubiServer =
    startServer(name, settings(trustStore))

  test("an engine serves the certificate issued by the intermediate CA, trusted by the root") {
    firstCertificate = issue()
    install(firstCertificate)
    val server = startServer("kyuubi-openbao-root", trustStoreOf(rootCa))
    // nothing but OpenBao KV holds the trust store password
    assert(server.getConf.getOption(ENGINE_SSL_TRUSTSTORE_PASSWORD.key).isEmpty)

    val engine = engineThrough(server, "first")
    val chain = servedChain(engine)
    assert(BigInt(chain.head.getSerialNumber) === firstCertificate.serialNumber)
    // the engine sends the intermediate CA, the server only knows the root
    assert(chain.exists(_.getSubjectX500Principal.getName.contains("Kyuubi Test Engine CA")))
  }

  test("engines started after a reissue serve the new certificate, running ones keep theirs") {
    val server = startServer("kyuubi-openbao-reissue", trustStoreOf(rootCa))
    val first = engineThrough(server, "first")

    val reissued = issue()
    assert(reissued.serialNumber !== firstCertificate.serialNumber)
    install(reissued)

    val second = engineThrough(server, "second")
    assert(second.refId !== first.refId)
    assert(servedSerial(second) === reissued.serialNumber)
    // the running engine loaded its key store at startup and still serves queries with it
    assert(engineThrough(server, "first") === first)
    assert(servedSerial(first) === firstCertificate.serialNumber)
  }

  test("an expired certificate is refused, naming the expiry, until a reissue") {
    val server = startServer("kyuubi-openbao-expiry", trustStoreOf(rootCa))
    val shortLived = issue(ttl = "10s")
    install(shortLived)
    val expiry = shortLived.certificate.getNotAfter.getTime
    eventually(timeout(1.minute), interval(1.second)) {
      assert(System.currentTimeMillis() > expiry + 1000)
    }
    // the engine starts with it, the server refuses it at the handshake
    assert(failureThrough(server, "expired").contains("the engine certificate has expired"))

    val renewed = issue()
    install(renewed)
    assert(servedSerial(engineThrough(server, "renewed")) === renewed.serialNumber)
  }

  test("a certificate issued for another host is refused, naming the subject alt names") {
    val server = startServer("kyuubi-openbao-wrong-host", trustStoreOf(rootCa))
    install(issue(sans = Seq("dns:other.invalid")))
    try {
      val failure = failureThrough(server, "wrong-host")
      assert(failure.contains("does not match"), failure)
      assert(failure.contains("subject alternative names"), failure)
    } finally {
      install(issue())
    }
  }

  test("a new root CA: both roots trusted during the switch, then the old engines are refused") {
    bao.enableSecretsEngine(newRootMount, "pki")
    newRootCa = bao.generateRootCa(newRootMount, "Kyuubi Test Root CA 2026")
    bao.createServerRole(newRootMount, role)

    val switching = startServer("kyuubi-openbao-both-roots", trustStoreOf(rootCa, newRootCa))
    val first = engineThrough(switching, "first")
    assert(servedSerial(first) === firstCertificate.serialNumber)
    val fromNewRoot = issue(mount = newRootMount)
    install(fromNewRoot)
    val newEngine = engineThrough(switching, "new-root")
    assert(servedSerial(newEngine) === fromNewRoot.serialNumber)

    val switched = startServer("kyuubi-openbao-new-root", trustStoreOf(newRootCa))
    assert(engineThrough(switched, "new-root") === newEngine)
    val failure = failureThrough(switched, "first")
    assert(failure.contains("the engine certificate is not trusted by"), failure)
  }

  test("the trust store password is read from OpenBao KV when a server starts") {
    // rotated in OpenBao together with a new trust store file
    trustStorePassword = s"engine-trust-store-${UUID.randomUUID()}"
    bao.putSecret(kvMount, trustStorePasswordSecret, Map("value" -> trustStorePassword))
    val rotated = trustStoreOf(rootCa, newRootCa)
    val server = startServer("kyuubi-openbao-rotated-password", rotated)
    assert(servedSerial(engineThrough(server, "first")) === firstCertificate.serialNumber)

    // a value in OpenBao that does not open the trust store stops the server from starting
    bao.putSecret(kvMount, trustStorePasswordSecret, Map("value" -> "not-the-password"))
    try {
      val e = intercept[Throwable](startServer("kyuubi-openbao-wrong-password", rotated))
      val messages = causes(e).flatMap(t => Option(t.getMessage)).mkString("\n")
      assert(messages.contains(ENGINE_SSL_TRUSTSTORE_PASSWORD.key), messages)
      assert(!messages.contains("not-the-password"), messages)
    } finally {
      bao.putSecret(kvMount, trustStorePasswordSecret, Map("value" -> trustStorePassword))
    }
  }
}

private[operation] class OpenBaoContainer(image: DockerImageName)
  extends GenericContainer[OpenBaoContainer](image)
