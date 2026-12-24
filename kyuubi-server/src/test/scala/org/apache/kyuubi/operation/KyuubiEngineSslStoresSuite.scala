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

import java.nio.file.{Files, Path, StandardCopyOption}
import java.nio.file.attribute.PosixFilePermissions
import java.security.cert.X509Certificate
import java.util.UUID

import org.apache.hadoop.security.alias.CredentialProviderFactory

import org.apache.kyuubi.{KeyStoreTestUtils, Utils}
import org.apache.kyuubi.KeyStoreTestUtils._
import org.apache.kyuubi.config.KyuubiConf._

/**
 * The key stores of engines and the trust stores of Kyuubi servers end to end: a server
 * forwards the key store location to a local engine, the engine reads its password from a
 * credential store and serves TLS, and the server verifies it. Every malformed store must fail
 * the engine or the server with a message that names the file and the setting to fix, and that
 * never contains a password.
 */
class KyuubiEngineSslStoresSuite extends WithEngineSslServers {
  import KyuubiOperationWithEngineSslSuite._

  override protected val namespace = "kyuubi_engine_ssl_stores"

  private lazy val dir: Path = Utils.createTempDir("engine-ssl-stores")

  private lazy val intermediateCa = generateIntermediateCa(dir, caKeyStore)

  /** Signed by the intermediate CA, holding the chain [engine, intermediate, root]. */
  private lazy val viaIntermediate =
    generateSignedKeyStore(dir, intermediateCa, alias = "via-intermediate")

  /** Signed by the intermediate CA, holding the engine certificate only. */
  private lazy val withoutIntermediate = writeKeyStore(
    dir,
    "no-intermediate",
    privateKeyOf(viaIntermediate),
    Seq(certificateOf(viaIntermediate)))

  private lazy val otherCa = generateCa(dir, cn = "Another Test CA")

  private def serialOf(store: Path): BigInt =
    BigInt(certificateOf(store).asInstanceOf[X509Certificate].getSerialNumber)

  /**
   * Server settings forwarding `keyStore` to engines, with a new credential store holding the
   * key store password, if any, and the trust store password.
   */
  private def settings(
      keyStore: Path,
      trustStore: Path = KeyStoreTestUtils.trustStore,
      keyStorePassword: Option[String] = Some(PASSWORD)): Map[String, String] = {
    val aliases = keyStorePassword.map(ENGINE_SSL_KEYSTORE_PASSWORD.key -> _).toSeq :+
      (ENGINE_SSL_TRUSTSTORE_PASSWORD.key -> passwordOf(trustStore))
    engineSslSettings(keyStore, trustStore) +
      (CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH ->
        createCredentialProvider(dir, aliases: _*))
  }

  private def assertEngineFails(
      subdomain: String,
      settings: Map[String, String],
      expected: String*): String =
    withServer(s"kyuubi-stores-$subdomain", settings) { server =>
      val failure = failureThrough(server, subdomain)
      expected.foreach(text => assert(failure.contains(text), failure))
      assert(!failure.contains(PASSWORD), failure)
      failure
    }

  test("JKS key and trust stores") {
    withServer("kyuubi-stores-jks", settings(goodJksKeyStore, jksTrustStore)) { server =>
      assert(servedSerial(engineThrough(server, "jks")) === serialOf(goodJksKeyStore))
    }
  }

  test("an engine sends its intermediate CA, the server only trusts the root") {
    withServer("kyuubi-stores-intermediate", settings(viaIntermediate)) { server =>
      val chain = servedChain(engineThrough(server, "intermediate"))
      assert(chain.size === 3)
      assert(BigInt(chain.head.getSerialNumber) === serialOf(viaIntermediate))
      assert(chain(1) === certificateOf(intermediateCa))
    }
  }

  test("a key store without its intermediate CA is refused unless the intermediate is trusted") {
    withServer("kyuubi-stores-root-only", settings(withoutIntermediate)) { server =>
      val failure = failureThrough(server, "no-intermediate")
      assert(failure.contains("the engine certificate is not trusted by"), failure)
    }
    val rootAndIntermediate =
      writeTrustStore(dir, Seq(certificateOf(caKeyStore), certificateOf(intermediateCa)))
    withServer(
      "kyuubi-stores-intermediate-trusted",
      settings(withoutIntermediate, rootAndIntermediate)) { server =>
      // the engine refused above is still running and is accepted now
      val engine = engineThrough(server, "no-intermediate")
      assert(servedChain(engine).size === 1)
    }
  }

  test("a trust store with several CAs accepts an engine signed by any of them") {
    val severalCas = generateTrustStore(dir, otherCa, caKeyStore)
    withServer("kyuubi-stores-several-cas", settings(goodKeyStore, severalCas)) { server =>
      assert(servedSerial(engineThrough(server, "several-cas")) === serialOf(goodKeyStore))
    }
  }

  test("a key password other than the key store password fails the engine") {
    val keyPassword = s"key-password-${UUID.randomUUID()}"
    val keyStore = writeKeyStore(
      dir,
      "key-password",
      privateKeyOf(goodKeyStore),
      chainOf(goodKeyStore),
      keyPassword = Some(keyPassword))
    val failure = assertEngineFails(
      "key-password",
      settings(keyStore),
      "Cannot recover the private key",
      ENGINE_SSL_KEYSTORE_PASSWORD.key)
    assert(!failure.contains(keyPassword), failure)
  }

  test("a key store without a private key fails the engine") {
    val certificatesOnly = writeTrustStore(dir, chainOf(goodKeyStore))
    assertEngineFails(
      "no-private-key",
      settings(certificatesOnly),
      certificatesOnly.toString,
      "contains no private key entry")
  }

  test("a damaged key store fails the engine, naming the path and the settings") {
    val damaged = dir.resolve(s"damaged-${UUID.randomUUID()}.p12")
    Files.write(damaged, "not a key store".getBytes("UTF-8"))
    assertEngineFails(
      "damaged",
      settings(damaged),
      s"Failed to load $damaged (${ENGINE_SSL_KEYSTORE_PATH.key})",
      ENGINE_SSL_KEYSTORE_PASSWORD.key,
      ENGINE_SSL_KEYSTORE_TYPE.key)
  }

  test("a missing key store fails the engine, naming the path, the user and the host") {
    val missing = dir.resolve(s"missing-${UUID.randomUUID()}.p12")
    assertEngineFails(
      "missing",
      settings(missing),
      s"$missing (${ENGINE_SSL_KEYSTORE_PATH.key}) does not exist for user ${Utils.currentUser}")
  }

  test("an unreadable key store fails the engine, naming the path and the user") {
    assume(Utils.currentUser != "root", "root reads files without read permission")
    val unreadable = dir.resolve(s"unreadable-${UUID.randomUUID()}.p12")
    Files.copy(goodKeyStore, unreadable, StandardCopyOption.REPLACE_EXISTING)
    Files.setPosixFilePermissions(unreadable, PosixFilePermissions.fromString("---------"))
    assertEngineFails(
      "unreadable",
      settings(unreadable),
      s"$unreadable (${ENGINE_SSL_KEYSTORE_PATH.key}) is not readable for user")
  }

  test("a credential store without the key store password fails the engine, naming the alias") {
    assertEngineFails(
      "no-password",
      settings(goodKeyStore, keyStorePassword = None),
      s"${ENGINE_SSL_KEYSTORE_PASSWORD.key} not configured")
  }

  test("a damaged or empty trust store stops the server from starting, naming the setting") {
    val damaged = dir.resolve(s"damaged-trust-${UUID.randomUUID()}.p12")
    Files.write(damaged, "not a trust store".getBytes("UTF-8"))
    val empty = writeTrustStore(dir, Nil)
    Seq(
      damaged -> s"Failed to load $damaged (${ENGINE_SSL_TRUSTSTORE_PATH.key})",
      empty -> s"Trust store $empty (${ENGINE_SSL_TRUSTSTORE_PATH.key}) contains no readable")
      .foreach { case (store, expected) =>
        val e = intercept[Throwable](
          startServer("kyuubi-stores-bad-trust", settings(goodKeyStore, store)))
        val messages = causes(e).flatMap(t => Option(t.getMessage)).mkString("\n")
        assert(messages.contains(expected), messages)
        assert(!messages.contains(PASSWORD), messages)
      }
  }
}
