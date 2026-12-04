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

package org.apache.kyuubi.service.authentication

import java.io.ByteArrayInputStream
import java.net.{InetAddress, ServerSocket, Socket}
import java.nio.charset.StandardCharsets.US_ASCII
import java.security.{KeyPair, KeyPairGenerator, KeyStore, MessageDigest, Signature}
import java.security.cert.{Certificate, CertificateException, CertificateFactory, X509Certificate}
import java.security.spec.ECGenParameterSpec
import java.util.Base64
import javax.net.ssl.{KeyManagerFactory, SSLContext, SSLEngine, TrustManager, X509ExtendedTrustManager}

/**
 * The self-signed certificate an engine serves TLS with. The private key never leaves the engine
 * process. The Kyuubi server recognizes the certificate by its fingerprint, which the engine
 * publishes in service discovery.
 */
class EngineCertificate private (
    val keyManagerFactory: KeyManagerFactory,
    val fingerprint: String) {

  def createServerSocket(port: Int, address: InetAddress): ServerSocket = {
    val context = SSLContext.getInstance("TLS")
    context.init(keyManagerFactory.getKeyManagers, null, null)
    context.getServerSocketFactory.createServerSocket(port, -1, address)
  }
}

object EngineCertificate {

  def generate(): EngineCertificate = {
    val generator = KeyPairGenerator.getInstance("EC")
    generator.initialize(new ECGenParameterSpec("secp256r1"))
    val keyPair = generator.generateKeyPair()
    val certificate = selfSign(keyPair)

    val password = Array.empty[Char]
    val keyStore = KeyStore.getInstance("PKCS12")
    keyStore.load(null, password)
    keyStore.setKeyEntry("engine", keyPair.getPrivate, password, Array[Certificate](certificate))
    val factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm)
    factory.init(keyStore, password)
    new EngineCertificate(factory, fingerprintOf(certificate))
  }

  /** Trusts only the certificate with the given fingerprint, whatever host it is served from. */
  def trustManager(fingerprint: String): TrustManager = new FingerprintTrustManager(fingerprint)

  private def fingerprintOf(certificate: X509Certificate): String =
    Base64.getUrlEncoder.withoutPadding.encodeToString(
      MessageDigest.getInstance("SHA-256").digest(certificate.getEncoded))

  // The JDK can parse certificates, but has no public API to create them. See RFC 5280, 4.1.
  private def selfSign(keyPair: KeyPair): X509Certificate = {
    val version = der(0xA0, der(0x02, Array[Byte](2)))
    val serialNumber = der(0x02, Array[Byte](1))
    // ecdsa-with-SHA256, 1.2.840.10045.4.3.2
    val algorithm = der(0x30, der(0x06, Array(0x2A, 0x86, 0x48, 0xCE, 0x3D, 4, 3, 2).map(_.toByte)))
    // commonName, 2.5.4.3
    val commonName =
      der(0x30, der(0x06, Array[Byte](0x55, 4, 3)), der(0x0C, "kyuubi-engine".getBytes(US_ASCII)))
    val name = der(0x30, der(0x31, commonName))
    // it is valid as long as the engine runs
    val validity = der(
      0x30,
      der(0x17, "700101000000Z".getBytes(US_ASCII)),
      der(0x18, "99991231235959Z".getBytes(US_ASCII)))
    val publicKey = keyPair.getPublic.getEncoded
    val content =
      der(0x30, version, serialNumber, algorithm, name, validity, name, publicKey)

    val signature = Signature.getInstance("SHA256withECDSA")
    signature.initSign(keyPair.getPrivate)
    signature.update(content)
    val certificate = der(0x30, content, algorithm, der(0x03, Array[Byte](0), signature.sign()))
    CertificateFactory.getInstance("X.509")
      .generateCertificate(new ByteArrayInputStream(certificate))
      .asInstanceOf[X509Certificate]
  }

  /** The DER encoding of an ASN.1 value. */
  private def der(tag: Int, content: Array[Byte]*): Array[Byte] = {
    val bytes = content.flatten.toArray
    val length =
      if (bytes.length < 0x80) {
        Array(bytes.length.toByte)
      } else {
        val digits = BigInt(bytes.length).toByteArray.dropWhile(_ == 0)
        (0x80 | digits.length).toByte +: digits
      }
    (tag.toByte +: length) ++ bytes
  }

  // An extended trust manager replaces all checks of the peer, including the host name.
  private class FingerprintTrustManager(fingerprint: String) extends X509ExtendedTrustManager {

    private def check(chain: Array[X509Certificate]): Unit = {
      if (fingerprintOf(chain.head) != fingerprint) {
        throw new CertificateException(
          "The engine certificate is not the one published in service discovery")
      }
    }

    override def checkServerTrusted(chain: Array[X509Certificate], authType: String): Unit =
      check(chain)

    override def checkServerTrusted(
        chain: Array[X509Certificate],
        authType: String,
        socket: Socket): Unit = check(chain)

    override def checkServerTrusted(
        chain: Array[X509Certificate],
        authType: String,
        engine: SSLEngine): Unit = check(chain)

    override def checkClientTrusted(chain: Array[X509Certificate], authType: String): Unit =
      throw new CertificateException("Client certificates are not supported")

    override def checkClientTrusted(
        chain: Array[X509Certificate],
        authType: String,
        socket: Socket): Unit = checkClientTrusted(chain, authType)

    override def checkClientTrusted(
        chain: Array[X509Certificate],
        authType: String,
        engine: SSLEngine): Unit = checkClientTrusted(chain, authType)

    override def getAcceptedIssuers: Array[X509Certificate] = Array.empty
  }
}
