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

package org.apache.kyuubi

import java.io.ByteArrayInputStream
import java.net.{HttpURLConnection, URL}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.security.{KeyFactory, PrivateKey}
import java.security.cert.{CertificateFactory, X509Certificate}
import java.security.spec.PKCS8EncodedKeySpec
import java.util.Base64
import javax.net.ssl.{HttpsURLConnection, SSLContext}

import scala.collection.JavaConverters._
import scala.io.Source

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.module.scala.DefaultScalaModule

/**
 * A certificate issued by the OpenBao PKI secrets engine.
 *
 * @param chain the issuing CAs, the nearest first, up to the root when OpenBao knows it
 */
case class IssuedCertificate(
    certificate: X509Certificate,
    chain: Seq[X509Certificate],
    privateKey: PrivateKey) {

  def serialNumber: BigInt = BigInt(certificate.getSerialNumber)

  /** A key store with the certificate, its chain and its key, as delivered to an engine host. */
  def writeKeyStore(
      dir: Path,
      alias: String = KeyStoreTestUtils.DEFAULT_ALIAS,
      storeType: String = "PKCS12",
      password: String = KeyStoreTestUtils.PASSWORD): Path =
    KeyStoreTestUtils.writeKeyStore(
      dir,
      alias,
      privateKey,
      certificate +: chain,
      storeType,
      password)
}

/**
 * A client of the OpenBao HTTP API with what the engine TLS tests need from it: a PKI with a
 * root and an intermediate CA issuing host certificates, a KV store for passwords, and tokens
 * restricted by policies. It only uses the JDK and Jackson, so that every module consuming the
 * kyuubi-common test-jar can use it.
 *
 * @param address e.g. https://localhost:8200
 * @param caCertificate the PEM CA certificate of the OpenBao listener, for an https address
 */
class OpenBaoClient(address: String, token: String, caCertificate: Option[Path] = None) {

  private val mapper = new ObjectMapper().registerModule(DefaultScalaModule)

  private lazy val sslContext: Option[SSLContext] = caCertificate.map { pem =>
    val certificates = OpenBaoTestUtils.parseCertificates(
      new String(Files.readAllBytes(pem), StandardCharsets.US_ASCII))
    val trustStore =
      KeyStoreTestUtils.writeTrustStore(Utils.createTempDir("openbao-client"), certificates)
    val context = SSLContext.getInstance("TLS")
    context.init(null, KeyStoreTestUtils.trustManagers(trustStore), null)
    context
  }

  /** Call the API at /v1/`path` and return the parsed response, failing on an error status. */
  def call(method: String, path: String, body: Map[String, Any] = Map.empty): JsonNode = {
    val connection = new URL(s"$address/v1/$path").openConnection().asInstanceOf[HttpURLConnection]
    (connection, sslContext) match {
      case (https: HttpsURLConnection, Some(context)) =>
        https.setSSLSocketFactory(context.getSocketFactory)
      case _ =>
    }
    try {
      connection.setRequestMethod(method)
      connection.setConnectTimeout(30000)
      connection.setReadTimeout(30000)
      connection.setRequestProperty("X-Vault-Token", token)
      if (method != "GET") {
        connection.setDoOutput(true)
        connection.setRequestProperty("Content-Type", "application/json")
        val out = connection.getOutputStream
        try out.write(mapper.writeValueAsBytes(body))
        finally out.close()
      }
      val status = connection.getResponseCode
      val stream = if (status < 400) connection.getInputStream else connection.getErrorStream
      val text = Option(stream).map { in =>
        try Source.fromInputStream(in, StandardCharsets.UTF_8.name()).mkString
        finally in.close()
      }.getOrElse("")
      if (status >= 400) {
        throw new IllegalStateException(s"OpenBao $method $path answered $status: $text")
      }
      if (text.trim.isEmpty) mapper.createObjectNode() else mapper.readTree(text)
    } finally {
      connection.disconnect()
    }
  }

  def enableSecretsEngine(path: String, engineType: String, version: Option[Int] = None): Unit =
    call(
      "POST",
      s"sys/mounts/$path",
      Map(
        "type" -> engineType,
        "options" -> version.map(v => Map("version" -> v.toString)).getOrElse(Map.empty),
        "config" -> Map("max_lease_ttl" -> "87600h")))

  /** Generate a root CA in the PKI mounted at `mount` and return its certificate. */
  def generateRootCa(mount: String, commonName: String): X509Certificate = {
    val data = call(
      "POST",
      s"$mount/root/generate/internal",
      Map("common_name" -> commonName, "ttl" -> "87600h", "key_type" -> "rsa")).path("data")
    OpenBaoTestUtils.parseCertificates(data.path("certificate").asText).head
  }

  /**
   * Generate an intermediate CA in the PKI mounted at `mount`, signed by the root CA of the PKI
   * mounted at `rootMount`, and return its certificate.
   */
  def generateIntermediateCa(
      mount: String,
      rootMount: String,
      commonName: String): X509Certificate = {
    val csr = call(
      "POST",
      s"$mount/intermediate/generate/internal",
      Map("common_name" -> commonName, "key_type" -> "rsa")).path("data").path("csr").asText
    val signed = call(
      "POST",
      s"$rootMount/root/sign-intermediate",
      Map(
        "csr" -> csr,
        "common_name" -> commonName,
        "ttl" -> "43800h",
        "format" -> "pem_bundle")).path("data").path("certificate").asText
    call("POST", s"$mount/intermediate/set-signed", Map("certificate" -> signed))
    OpenBaoTestUtils.parseCertificates(signed).head
  }

  /** A role issuing server certificates for any name, the way an operator sets up hosts. */
  def createServerRole(mount: String, role: String): Unit =
    call(
      "POST",
      s"$mount/roles/$role",
      Map(
        "allow_any_name" -> true,
        "allow_ip_sans" -> true,
        "enforce_hostnames" -> false,
        "server_flag" -> true,
        "client_flag" -> false,
        "key_type" -> "rsa",
        "key_bits" -> 2048,
        "max_ttl" -> "720h"))

  /**
   * Issue a certificate with the role `role` of the PKI mounted at `mount`.
   *
   * @param sans subject alternative names in the keytool form of
   *             [[KeyStoreTestUtils.defaultSans]], e.g. dns:localhost or ip:127.0.0.1
   */
  def issue(
      mount: String,
      role: String,
      commonName: String,
      sans: Seq[String],
      ttl: String = "24h"): IssuedCertificate = {
    val dnsNames = sans.filter(_.startsWith("dns:")).map(_.stripPrefix("dns:"))
    val ips = sans.filter(_.startsWith("ip:")).map(_.stripPrefix("ip:"))
    val data = call(
      "POST",
      s"$mount/issue/$role",
      Map(
        "common_name" -> commonName,
        "alt_names" -> dnsNames.mkString(","),
        "ip_sans" -> ips.mkString(","),
        "exclude_cn_from_sans" -> true,
        "ttl" -> ttl,
        "private_key_format" -> "pkcs8")).path("data")
    val certificate = OpenBaoTestUtils.parseCertificates(data.path("certificate").asText).head
    val caChain = data.path("ca_chain").elements().asScala.toSeq
      .flatMap(node => OpenBaoTestUtils.parseCertificates(node.asText))
    val chain =
      if (caChain.nonEmpty) caChain
      else OpenBaoTestUtils.parseCertificates(data.path("issuing_ca").asText)
    IssuedCertificate(
      certificate,
      chain.filterNot(_ == certificate),
      OpenBaoTestUtils.parsePrivateKey(data.path("private_key").asText))
  }

  /** Write `data` as the latest version of the KV version 2 secret `path` of `mount`. */
  def putSecret(mount: String, path: String, data: Map[String, String]): Unit =
    call("POST", s"$mount/data/$path", Map("data" -> data))

  def writePolicy(name: String, policy: String): Unit =
    call("PUT", s"sys/policies/acl/$name", Map("policy" -> policy))

  /** A new token with the given policies and the default one, which lets it look itself up. */
  def createToken(policies: Seq[String], ttl: String = "24h"): String =
    call(
      "POST",
      "auth/token/create",
      Map("policies" -> policies, "ttl" -> ttl))
      .path("auth").path("client_token").asText
}

object OpenBaoTestUtils {

  val IMAGE: String = sys.env.getOrElse("KYUUBI_IT_OPENBAO_IMAGE", "openbao/openbao:2.2.0")

  val PORT = 8200

  /** The CA certificate of the listener of [[devServerCommand]], inside the container. */
  val DEV_TLS_CA = "/tmp/openbao-tls/vault-ca.pem"

  /** Printed once the dev server is unsealed and serves requests. */
  val READY_LOG_REGEX = ".*Development mode should NOT be used in production.*"

  /**
   * The entrypoint arguments for `sh` of a dev server listening with TLS on all addresses. Its
   * certificate covers localhost and 127.0.0.1, and its CA is written to [[DEV_TLS_CA]].
   */
  def devServerCommand(rootToken: String, listenAddress: String = s"0.0.0.0:$PORT"): Seq[String] =
    Seq(
      "-c",
      "mkdir -p /tmp/openbao-tls && exec bao server -dev -dev-tls " +
        s"-dev-tls-cert-dir=/tmp/openbao-tls -dev-listen-address=$listenAddress " +
        s"-dev-root-token-id=$rootToken")

  /** The certificates of a PEM text, in order. */
  def parseCertificates(pem: String): Seq[X509Certificate] = {
    val factory = CertificateFactory.getInstance("X.509")
    factory.generateCertificates(new ByteArrayInputStream(pem.getBytes(StandardCharsets.US_ASCII)))
      .asScala.toSeq.map(_.asInstanceOf[X509Certificate])
  }

  /** An RSA private key in the PKCS#8 PEM form, "BEGIN PRIVATE KEY". */
  def parsePrivateKey(pem: String): PrivateKey = {
    val body = pem.split("\n").map(_.trim).filterNot(_.startsWith("-----")).mkString
    KeyFactory.getInstance("RSA")
      .generatePrivate(new PKCS8EncodedKeySpec(Base64.getDecoder.decode(body)))
  }

  /** The PEM form of a certificate. */
  def toPem(certificate: X509Certificate): String = {
    val body = Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII))
      .encodeToString(certificate.getEncoded)
    s"-----BEGIN CERTIFICATE-----\n$body\n-----END CERTIFICATE-----\n"
  }
}
