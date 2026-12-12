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
   * The connection hook providers override. The two-arg variant delegates here, so a
   * third-party provider written against the one-arg shape keeps working under the
   * bootstrap-aware dispatch.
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
    info(s"Starting to get connection to $url")
    val connection = DriverManager.getConnection(url, properties)
    info(s"Got the connection to $url")
    connection
  }

  /**
   * @param bootstrap whether this connection belongs to the engine startup itself (the
   *                  `kyuubi.engine.jdbc.initialize.sql` of a starting engine) rather than to a
   *                  client session; a provider may treat the two differently, e.g. skip a
   *                  session-user switch that no session has asked for yet. Providers that
   *                  don't care delegate to [[getConnection(kyuubiConf)]].
   */
  def getConnection(kyuubiConf: KyuubiConf, bootstrap: Boolean): Connection =
    getConnection(kyuubiConf)
}
