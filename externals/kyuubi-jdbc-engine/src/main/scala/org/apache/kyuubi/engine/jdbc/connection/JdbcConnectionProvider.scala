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
package org.apache.kyuubi.engine.jdbc.connection

import java.sql.{Connection, DriverManager}
import java.util.Properties

import org.apache.kyuubi.Logging
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf._
import org.apache.kyuubi.engine.jdbc.util.SupportServiceLoader
import org.apache.kyuubi.util.KyuubiHadoopUtils

abstract class JdbcConnectionProvider extends SupportServiceLoader with Logging {

  override def name(): String = classOf[JdbcConnectionProvider].getName

  val driverClass: String

  def canHandle(providerClass: String): Boolean = {
    driverClass.equalsIgnoreCase(providerClass)
  }

  /**
   * Extra driver properties derived from the (session) configuration, e.g. a delegation user.
   * Applied after `kyuubi.engine.jdbc.connection.properties`.
   */
  protected def connectionProperties(kyuubiConf: KyuubiConf): Map[String, String] = Map.empty

  /**
   * Whether this provider runs each session as the Kyuubi session user when session
   * impersonation is enabled for it (e.g. the StarRocks provider with its EXECUTE AS switch).
   * With impersonation enabled, a provider without this capability must not be picked
   * implicitly: sessions would silently run as the engine's own account.
   */
  def supportsSessionImpersonation: Boolean = false

  /**
   * The connection hook providers override. The contract stays one-arg: engine startup and
   * client sessions both land here, and a provider that must treat the startup differently
   * mixes in [[BootstrapConnectionProvider]] instead of widening this signature.
   */
  def getConnection(kyuubiConf: KyuubiConf): Connection = {
    val properties = new Properties()
    val url = kyuubiConf.get(ENGINE_JDBC_CONNECTION_URL).get
    val user = kyuubiConf.get(ENGINE_JDBC_CONNECTION_USER)
    if (user.isDefined) {
      properties.setProperty("user", user.get)
    }

    // with propagateCredential the session user's password is written into the conf at runtime
    // and must not be shadowed by a static credential store alias
    val password =
      if (kyuubiConf.get(ENGINE_JDBC_CONNECTION_PROPAGATECREDENTIAL)) {
        kyuubiConf.get(ENGINE_JDBC_CONNECTION_PASSWORD)
      } else {
        KyuubiHadoopUtils.getPassword(kyuubiConf, ENGINE_JDBC_CONNECTION_PASSWORD)
      }
    if (password.isDefined) {
      properties.setProperty("password", password.get)
    }
    kyuubiConf.get(ENGINE_JDBC_CONNECTION_PROPERTIES).foreach { prop =>
      val tuple = prop.split("=", 2).map(_.trim)
      properties.setProperty(tuple(0), tuple(1))
    }
    connectionProperties(kyuubiConf).foreach { case (k, v) => properties.setProperty(k, v) }
    info(s"Starting to get connection to ${JdbcConnectionProvider.redactedUrl(url)}")
    val connection = DriverManager.getConnection(url, properties)
    info(s"Got the connection to ${JdbcConnectionProvider.redactedUrl(url)}")
    connection
  }
}

object JdbcConnectionProvider {

  /**
   * The URL is logged before and after connecting, and credentials reach it in two shapes:
   * allowed TLS options carry truststore passwords, and some drivers accept
   * `user:password@host` in the authority. Authority credentials are masked there and
   * values of any *password query parameter are masked in the query, so neither reaches
   * the logs. The parameter name is decoded before the check, matching the validator: a
   * valid %-encoded parameter name must not escape the mask.
   */
  private[connection] def redactedUrl(url: String): String = {
    // credentials can also sit in the URL authority (user:pass@host); masked only there -
    // a `user@realm` shape inside the query (e.g. servicePrincipalName) is not a secret
    val authorityMasked = {
      val schemeEnd = url.indexOf("://")
      if (schemeEnd < 0) {
        url
      } else {
        val authorityStart = schemeEnd + 3
        val candidates = Seq(url.indexOf('/', authorityStart), url.indexOf('?', authorityStart))
          .filter(_ >= 0)
        val authorityEnd = if (candidates.isEmpty) url.length else candidates.min
        val authority = url.substring(authorityStart, authorityEnd)
        val at = authority.lastIndexOf('@')
        if (at >= 0) {
          url.substring(0, authorityStart) + "***" + url.substring(authorityStart + at)
        } else {
          url
        }
      }
    }
    val query = authorityMasked.indexOf('?')
    if (query < 0) {
      authorityMasked
    } else {
      authorityMasked.substring(0, query + 1) +
        authorityMasked.substring(query + 1).split("&").map { pair =>
          val eq = pair.indexOf('=')
          if (eq > 0) {
            val rawName = pair.substring(0, eq)
            val name =
              try {
                java.net.URLDecoder.decode(rawName, java.nio.charset.StandardCharsets.UTF_8)
              } catch {
                case _: IllegalArgumentException => rawName
              }
            if (name.toLowerCase(java.util.Locale.ROOT).contains("password")) {
              s"$rawName=***"
            } else {
              pair
            }
          } else {
            pair
          }
        }.mkString("&")
    }
  }
}
