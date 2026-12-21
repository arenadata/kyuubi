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
package org.apache.kyuubi.engine.jdbc.starrocks

import java.sql.Connection
import java.util.Locale
import java.util.regex.Pattern

import scala.util.Try
import scala.util.control.NonFatal

import org.apache.kyuubi.KyuubiSQLException
import org.apache.kyuubi.Logging
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf.{ENGINE_JDBC_CONNECTION_PROPAGATECREDENTIAL, ENGINE_JDBC_CONNECTION_PROPERTIES, ENGINE_JDBC_CONNECTION_URL, ENGINE_JDBC_DRIVER_CLASS, ENGINE_JDBC_SHORT_NAME, ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED}
import org.apache.kyuubi.config.KyuubiReservedKeys.KYUUBI_SESSION_USER_KEY
import org.apache.kyuubi.engine.jdbc.connection.BootstrapConnectionProvider
import org.apache.kyuubi.engine.jdbc.connection.ConnectionProvider
import org.apache.kyuubi.engine.jdbc.mysql.MySQL8ConnectionProvider

class StarRocksConnectionProvider
  extends MySQL8ConnectionProvider
  with BootstrapConnectionProvider {

  override val name: String = classOf[StarRocksConnectionProvider].getName

  override def supportsSessionImpersonation: Boolean = true

  /**
   * StarRocks speaks the MySQL protocol; both drivers work. The MariaDB driver is the one
   * that implements the MariaDB auth_gssapi_client dialect StarRocks uses for Kerberos
   * authentication, so a Kerberos-authenticated FE is reached through it.
   */
  override def canHandle(providerClass: String): Boolean =
    StarRocksConnectionProvider.SUPPORTED_DRIVERS.exists(_.equalsIgnoreCase(providerClass))

  /**
   * Direct public SPI calls land here: they are session connections, so they take the full
   * impersonation path (fail-closed when no session user), not the base implementation.
   */
  override def getConnection(kyuubiConf: KyuubiConf): Connection = {
    if (!kyuubiConf.get(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED)) {
      super.getConnection(kyuubiConf)
    } else {
      StarRocksConnectionProvider.checkNoPropagateCredential(kyuubiConf)
      // the operator's declared driver is authoritative; the resolved one is a fallback, and
      // if neither is available the combo check is skipped (the base connection fails later)
      val driverClass = kyuubiConf.get(ENGINE_JDBC_DRIVER_CLASS)
        .orElse(Try(ConnectionProvider.getDriverClass(kyuubiConf)).toOption)
      StarRocksConnectionProvider.validateConnectionOptions(
        kyuubiConf.get(ENGINE_JDBC_CONNECTION_URL).get,
        kyuubiConf.get(ENGINE_JDBC_CONNECTION_PROPERTIES),
        kyuubiConf.get(ENGINE_JDBC_SHORT_NAME),
        driverClass)
      val userName = kyuubiConf.getOption(KYUUBI_SESSION_USER_KEY)
        .map(_.trim)
        .filter(_.nonEmpty)
        .map(StarRocksConnectionProvider.validateUserName)
        .getOrElse {
          throw KyuubiSQLException(
            s"${ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED.key} is enabled, but the session " +
              s"has no user ($KYUUBI_SESSION_USER_KEY); refusing to connect to StarRocks as " +
              "the engine's own user")
        }
      // super.getConnection(conf), not getConnection(conf): the one-arg override would
      // re-enter the impersonation path above
      val connection = super.getConnection(kyuubiConf)
      // executeAs closes the connection itself when the switch fails
      StarRocksConnectionProvider.executeAs(connection, userName)
      info(s"StarRocks session runs as $userName")
      connection
    }
  }

  /**
   * The engine startup bootstrap (kyuubi.engine.jdbc.initialize.sql) belongs to the engine's
   * own user: its conf carries the owner's session user, which is no one to switch to. With
   * the impersonation flag on, the connection options are validated like a session's, so a
   * bad URL or property fails the engine at startup instead of on the first client session;
   * with the flag off the operator picked this provider without the impersonation contract,
   * and its connection options are none of this feature's business.
   */
  override def getBootstrapConnection(kyuubiConf: KyuubiConf): Connection = {
    if (kyuubiConf.get(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED)) {
      StarRocksConnectionProvider.checkNoPropagateCredential(kyuubiConf)
      // the operator's declared driver is authoritative; the resolved one is a fallback, and
      // if neither is available the combo check is skipped (the base connection fails later)
      val driverClass = kyuubiConf.get(ENGINE_JDBC_DRIVER_CLASS)
        .orElse(Try(ConnectionProvider.getDriverClass(kyuubiConf)).toOption)
      StarRocksConnectionProvider.validateConnectionOptions(
        kyuubiConf.get(ENGINE_JDBC_CONNECTION_URL).get,
        kyuubiConf.get(ENGINE_JDBC_CONNECTION_PROPERTIES),
        kyuubiConf.get(ENGINE_JDBC_SHORT_NAME),
        driverClass)
    }
    info("Running the engine bootstrap connection as the engine's own user")
    super.getConnection(kyuubiConf)
  }
}

object StarRocksConnectionProvider extends Logging {

  /** Both drivers speak the MySQL protocol StarRocks uses. */
  val SUPPORTED_DRIVERS: Set[String] = Set(
    "com.mysql.cj.jdbc.Driver",
    "org.mariadb.jdbc.Driver")

  private val SUPPORTED_URL_SCHEMES: Seq[String] = Seq("jdbc:mysql://", "jdbc:mariadb://")

  /**
   * The switch is built as `EXECUTE AS '<user>'@'%'`, so only the characters a Kyuubi
   * authenticated short name can contain are accepted; a name carrying a realm or host part
   * (StarRocks does not accept them in a user identity) is rejected before any SQL is built.
   */
  private val USER_NAME_PATTERN: Pattern = Pattern.compile("[A-Za-z0-9_.-]+")

  /** @return the trimmed user name, accepted only in the short (no realm, no host) form */
  def validateUserName(userName: String): String = {
    val trimmed = userName.trim
    if (!USER_NAME_PATTERN.matcher(trimmed).matches()) {
      throw KyuubiSQLException(
        s"StarRocks session user '$trimmed' is not a short name; only " +
          s"${USER_NAME_PATTERN.pattern()} is accepted for the EXECUTE AS switch")
    }
    trimmed
  }

  def executeAsStatement(userName: String): String = s"EXECUTE AS '$userName'@'%' WITH NO REVERT"

  /**
   * The operator names every connection option explicitly: an allow-list closes the whole
   * family of indirect driver settings at once - `useConfigs=coldFusion` expands into
   * autoReconnect after any string check, dnsSrv turns a single-host URL into failover,
   * and options like them transparently run SQL as the engine's own user, without the
   * EXECUTE AS switch.
   */
  private val ALLOWED_CONNECTION_OPTIONS: Set[String] = Set(
    "usessl",
    "sslmode",
    "verifyservercertificate",
    "requiressl",
    "servertimezone",
    "connectiontimezone",
    "characterencoding",
    "connectioncollation",
    "connecttimeout",
    "sockettimeout",
    "allowpublickeyretrieval",
    "usecompression",
    "maxallowedpacket",
    // TLS verification (MariaDB Connector/J): pin the server certificate or point at a
    // truststore; both drivers share sslmode. MySQL Connector/J names its truststore
    // options differently
    "serversslcert",
    "truststore",
    "truststoretype",
    "truststorepassword",
    "trustcertificatekeystoreurl",
    "trustcertificatekeystoretype",
    "trustcertificatekeystorepassword",
    // the kerberos SPN override for the GSSAPI path
    "serviceprincipalname")

  private[jdbc] def validateConnectionOptions(
      url: String,
      properties: Seq[String],
      dialectName: Option[String] = None,
      driverClass: Option[String] = None): Unit = {
    val lower = url.toLowerCase(Locale.ROOT)
    val prefix = SUPPORTED_URL_SCHEMES.find(lower.startsWith).getOrElse {
      throw KyuubiSQLException(
        s"StarRocks connection URL must start with one of " +
          s"${SUPPORTED_URL_SCHEMES.mkString("[", ", ", "]")}")
    }
    if (driverClass.exists(_.equalsIgnoreCase("org.mariadb.jdbc.Driver")) &&
      prefix == "jdbc:mysql://" && !dialectName.exists(_.equalsIgnoreCase("starrocks"))) {
      // URL-based dialect resolution yields the MySQL dialect, whose negative streaming
      // fetch size the MariaDB driver rejects - the engine would start and only fail at
      // the first statement
      throw KyuubiSQLException(
        "The MariaDB driver with a jdbc:mysql:// URL resolves to the MySQL dialect and " +
          "fails on the first statement: use a jdbc:mariadb:// URL, or pin the dialect " +
          "with kyuubi.engine.jdbc.type=starrocks " +
          s"(got ${dialectName.getOrElse("unset")})")
    }
    val authority = {
      val rest = url.substring(prefix.length)
      // Connector/J makes the /database segment optional, so the authority ends at the
      // first of '/' and '?' - "jdbc:mysql://fe:9030?sslMode=..." is a valid single-host URL
      val slash = rest.indexOf('/')
      val queryMark = rest.indexOf('?')
      val boundary =
        if (slash < 0) queryMark
        else if (queryMark < 0) slash
        else math.min(slash, queryMark)
      if (boundary < 0) rest else rest.substring(0, boundary)
    }
    // the authority must be exactly host[:port]: Connector/J also accepts address=(...)
    // elements, which carry their own host settings and options and can turn the URL into
    // a reconnecting or failover one
    if (!Pattern.compile("^[A-Za-z0-9._-]+(:\\d+)?$").matcher(authority).matches()) {
      throw KyuubiSQLException(
        "StarRocks connection URL authority must be host[:port]: address=(...) elements " +
          "and host lists allow a silent reconnect or failover as the engine's own user, " +
          "without the EXECUTE AS switch")
    }
    val query = url.indexOf('?')
    if (query >= 0) {
      // split the raw query first and decode each parameter on its own: Connector/J parses
      // the query before decoding, so a %-encoded "&" inside a value (e.g. a truststore
      // password) belongs to that value and must not split into a phantom option
      val notAllowed = url.substring(query + 1).split("&").flatMap { pair =>
        val eq = pair.indexOf('=')
        val rawKey = if (eq < 0) pair else pair.substring(0, eq)
        val key =
          try {
            java.net.URLDecoder.decode(rawKey, java.nio.charset.StandardCharsets.UTF_8).trim
          } catch {
            case _: IllegalArgumentException =>
              rawKey.trim // a malformed URL fails in the driver later
          }
        if (ALLOWED_CONNECTION_OPTIONS.contains(key.toLowerCase(Locale.ROOT))) None else Some(key)
      }.distinct
      if (notAllowed.nonEmpty) {
        throw KyuubiSQLException(
          s"StarRocks connection URL options ${notAllowed.mkString("[", ", ", "]")} are not " +
            "on the allow-list for the impersonated engine: options like autoReconnect, " +
            "dnsSrv or useConfigs can transparently reconnect or switch hosts as the " +
            "engine's own user, without the EXECUTE AS switch")
      }
    }
    val propertiesNotAllowed = properties.flatMap { entry =>
      val eq = entry.indexOf('=')
      val key = (if (eq < 0) entry else entry.substring(0, eq)).trim
      if (ALLOWED_CONNECTION_OPTIONS.contains(key.toLowerCase(Locale.ROOT))) None else Some(key)
    }.distinct
    if (propertiesNotAllowed.nonEmpty) {
      throw KyuubiSQLException(
        s"StarRocks connection properties ${propertiesNotAllowed.mkString("[", ", ", "]")} " +
          "are not on the allow-list for the impersonated engine: options like " +
          "autoReconnect, dnsSrv or useConfigs can transparently reconnect or switch " +
          "hosts as the engine's own user, without the EXECUTE AS switch")
    }
    if (prefix == "jdbc:mariadb://") {
      // the dialect registry has no "mariadb" entry, so URL-based resolution would only fail
      // at the first statement; require the explicit StarRocks dialect up front
      val dialect = dialectName.getOrElse("mariadb")
      if (!dialect.equalsIgnoreCase("starrocks")) {
        throw KyuubiSQLException(
          "A MariaDB Connector/J URL reaches StarRocks only with the StarRocks dialect: set " +
            s"kyuubi.engine.jdbc.type=starrocks (got $dialect)")
      }
    }
  }

  /**
   * Runs the switch and closes the connection itself when it fails: a connection that did
   * not complete the switch must never be handed out, further statements on it would run as
   * the engine's own user. Failures are wrapped in [[KyuubiSQLException]]; an `Error` (e.g.
   * a `LinkageError` from a broken driver) propagates as-is after the close. The statement
   * is closed quietly too, so a close failure can never shadow the switch failure.
   */
  private[jdbc] def executeAs(connection: Connection, userName: String): Unit = {
    def switchFailure(e: Throwable): KyuubiSQLException =
      KyuubiSQLException(
        s"Failed to switch the StarRocks connection to the session user $userName",
        e)
    val statement =
      try connection.createStatement()
      catch {
        case NonFatal(e) =>
          closeQuietly(connection)
          throw switchFailure(e)
        case e: Throwable =>
          closeQuietly(connection)
          throw e
      }
    try {
      statement.execute(executeAsStatement(userName))
    } catch {
      case NonFatal(e) =>
        closeQuietly(connection)
        throw switchFailure(e)
      case e: Throwable =>
        closeQuietly(connection)
        throw e
    } finally {
      closeQuietly(statement)
    }
  }

  private def closeQuietly(resource: AutoCloseable): Unit =
    try resource.close()
    catch { case _: Throwable => } // the switch failure is the one to report

  /**
   * Connecting with the session user's own password is an alternative identity mechanism:
   * it cannot be mixed with the EXECUTE AS switch. Checked on both the session and the
   * bootstrap paths, so a misconfigured engine fails at startup instead of on the first
   * client session.
   */
  def checkNoPropagateCredential(kyuubiConf: KyuubiConf): Unit = {
    if (kyuubiConf.get(ENGINE_JDBC_CONNECTION_PROPAGATECREDENTIAL)) {
      throw KyuubiSQLException(
        s"${ENGINE_JDBC_CONNECTION_PROPAGATECREDENTIAL.key} cannot be combined with " +
          s"${ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED.key}")
    }
  }
}
