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

import org.apache.kyuubi.KyuubiFunSuite
import org.apache.kyuubi.KyuubiSQLException
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf.{ENGINE_JDBC_CONNECTION_PROVIDER, ENGINE_JDBC_CONNECTION_URL, ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED}
import org.apache.kyuubi.engine.jdbc.connection.ConnectionProvider
import org.apache.kyuubi.engine.jdbc.mysql.MySQLConnectionProvider

class StarRocksConnectionProviderSuite extends KyuubiFunSuite {

  import StarRocksConnectionProvider._

  private val providers = Seq(new MySQLConnectionProvider, new StarRocksConnectionProvider)

  test("short user names are accepted and trimmed") {
    assert(validateUserName("alice") === "alice")
    assert(validateUserName(" alice ") === "alice")
    assert(validateUserName("Alice.28-x_9") === "Alice.28-x_9")
  }

  test("a user name carrying a realm, host, quotes or separators is rejected") {
    Seq(
      "",
      " ",
      "alice@EXAMPLE.COM",
      "alice@['EXAMPLE.com']",
      "alice'@'root",
      "a;b",
      "a b",
      "a\\b",
      // a non-ASCII name must not match the short-name pattern; it is built at runtime to
      // keep the source ASCII
      Seq(0x430, 0x43B, 0x438, 0x441, 0x430).map(_.toChar).mkString).foreach { name =>
      val e = intercept[KyuubiSQLException](validateUserName(name))
      assert(e.getMessage.contains("is not a short name"), name)
    }
  }

  test("the switch statement is quoted and pinned to the default host") {
    assert(executeAsStatement("alice") === "EXECUTE AS 'alice'@'%' WITH NO REVERT")
  }

  test("connection override session conf keys are protected") {
    Seq(
      "kyuubi.engine.jdbc.connection.user",
      "kyuubi.engine.jdbc.connection.PASSWORD",
      "kyuubi.engine.jdbc.connection.url",
      "kyuubi.engine.jdbc.connection.provider",
      "kyuubi.engine.jdbc.connection.propagateCredential",
      "kyuubi.engine.jdbc.driver.class",
      "kyuubi.engine.jdbc.dialect",
      "kyuubi.engine.jdbc.type",
      "kyuubi.engine.jdbc.initialize.sql",
      "kyuubi.engine.jdbc.session.initialize.sql",
      "kyuubi.engine.jdbc.starrocks.impersonation.enabled",
      "kyuubi.engine.jdbc.impala.impersonation.enabled").foreach { key =>
      assert(isProtectedSessionConfKey(key), key)
    }
    Seq(
      "kyuubi.engine.jdbc.fetch.size",
      "kyuubi.engine.jdbc.metadata.operation.timeout",
      "kyuubi.session.use.database").foreach { key =>
      assert(!isProtectedSessionConfKey(key), key)
    }
  }

  test("client session conf may not override connection settings") {
    val e = intercept[KyuubiSQLException](checkNoForbiddenSessionConf(
      Map("kyuubi.engine.jdbc.connection.user" -> "root", "use:database" -> "db"),
      propagateCredential = false))
    assert(e.getMessage.contains("kyuubi.engine.jdbc.connection.user"))
  }

  test("propagateCredential cannot be combined with impersonation") {
    val e = intercept[KyuubiSQLException](
      checkNoForbiddenSessionConf(Map.empty, propagateCredential = true))
    assert(e.getMessage.contains("propagateCredential"))
  }

  test("a session conf without connection overrides passes") {
    checkNoForbiddenSessionConf(Map("use:database" -> "db"), propagateCredential = false)
  }

  test("implicit provider pick is refused when impersonation is on and several match") {
    val conf = KyuubiConf(false).set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, true)
    val e = intercept[IllegalArgumentException](
      ConnectionProvider.selectProvider(providers, conf))
    assert(e.getMessage.contains(ENGINE_JDBC_CONNECTION_PROVIDER.key))
  }

  test("an explicit provider name is honored when impersonation is on") {
    val conf = KyuubiConf(false)
      .set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, true)
      .set(ENGINE_JDBC_CONNECTION_PROVIDER, classOf[StarRocksConnectionProvider].getName)
    assert(
      ConnectionProvider.selectProvider(providers, conf).isInstanceOf[StarRocksConnectionProvider])
  }

  test("a single matching provider is picked implicitly, impersonation off or on") {
    val only = Seq(new StarRocksConnectionProvider)
    Seq(false, true).foreach { flag =>
      val conf = KyuubiConf(false).set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, flag)
      assert(ConnectionProvider.selectProvider(only, conf) eq only.head)
    }
  }

  test("both MySQL and MariaDB drivers are handled by the StarRocks provider") {
    val provider = new StarRocksConnectionProvider
    assert(provider.canHandle("com.mysql.cj.jdbc.Driver"))
    assert(provider.canHandle("org.mariadb.jdbc.Driver"))
    assert(provider.canHandle("com.mysql.cj.jdbc.DRIVER"))
    assert(!provider.canHandle("oracle.jdbc.OracleDriver"))
  }

  test("a provider without the switch is refused when impersonation is on") {
    val conf = KyuubiConf(false)
      .set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, true)
      .set(ENGINE_JDBC_CONNECTION_PROVIDER, classOf[MySQLConnectionProvider].getName)
    val e = intercept[IllegalArgumentException](
      ConnectionProvider.selectProvider(providers, conf))
    assert(e.getMessage.contains("does not run sessions as the Kyuubi session user"))
  }

  test("only the StarRocks provider claims session impersonation") {
    assert(!(new MySQLConnectionProvider).supportsSessionImpersonation)
    assert((new StarRocksConnectionProvider).supportsSessionImpersonation)
  }

  test("the MariaDB URL scheme passes validation") {
    Seq(
      "jdbc:mariadb://fe:9030/db",
      "jdbc:mariadb://fe:9030/db?useSSL=false").foreach { url =>
      StarRocksConnectionProvider.validateConnectionOptions(url, Seq.empty, Some("starrocks"))
    }
    val e = intercept[KyuubiSQLException](
      StarRocksConnectionProvider.validateConnectionOptions(
        "jdbc:oracle://fe:1521/db",
        Seq.empty,
        Some("starrocks")))
    assert(e.getMessage.contains("must start with"))
  }

  test("a MariaDB URL requires the explicit StarRocks dialect") {
    // URL-based dialect resolution would yield "mariadb", which the registry has no entry
    // for: the engine would start and only fail at the first statement
    Seq(None, Some("mariadb"), Some("mysql")).foreach { dialect =>
      val e = intercept[KyuubiSQLException](
        StarRocksConnectionProvider.validateConnectionOptions(
          "jdbc:mariadb://fe:9030/db",
          Seq.empty,
          dialect))
      assert(e.getMessage.contains("kyuubi.engine.jdbc.type=starrocks"), dialect)
    }
    StarRocksConnectionProvider.validateConnectionOptions(
      "jdbc:mariadb://fe:9030/db",
      Seq.empty,
      Some("starrocks"))
    // a mysql:// URL resolves to the existing mysql dialect, no explicit type needed
    StarRocksConnectionProvider.validateConnectionOptions(
      "jdbc:mysql://fe:9030/db",
      Seq.empty,
      Some("mysql"))
  }

  test("connection options on the allow-list pass validation") {
    Seq(
      "jdbc:mysql://fe:9030",
      "jdbc:mysql://fe:9030/db",
      "jdbc:mysql://fe:9030/db?useSSL=false&connectTimeout=30000&allowPublicKeyRetrieval=true",
      "jdbc:mysql://fe:9030/db?serverTimezone=UTC&socketTimeout=60000")
      .foreach(url => StarRocksConnectionProvider.validateConnectionOptions(url, Seq.empty))
    StarRocksConnectionProvider.validateConnectionOptions(
      "jdbc:mysql://fe:9030/db",
      Seq("useSSL=false", "connectTimeout=30000"))
  }

  test("the public one-arg getConnection fails closed when impersonation is on " +
    "without a session user") {
    val conf = KyuubiConf(false)
      .set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, true)
      .set(ENGINE_JDBC_CONNECTION_URL, "jdbc:mysql://127.0.0.1:1/db")
    val e = intercept[KyuubiSQLException](new StarRocksConnectionProvider().getConnection(conf))
    // thrown before any JDBC connect attempt: reaching DriverManager would surface
    // a plain java.sql.SQLException instead
    assert(e.getMessage.contains("refusing to connect"))
  }

  test("TLS options of both drivers pass validation") {
    // MariaDB Connector/J: pin the server certificate, no truststore distribution needed
    Seq(
      "jdbc:mariadb://fe:9030/db?sslMode=VERIFY_IDENTITY&serverSslCert=/etc/ssl/certs/fe.crt",
      "jdbc:mariadb://fe:9030/db?sslMode=VERIFY_CA&trustStore=/etc/ssl/certs/ts.jks" +
        "&trustStoreType=JKS&trustStorePassword=secret",
      "jdbc:mysql://fe:9030/db?sslMode=VERIFY_CA",
      "jdbc:mysql://fe:9030/db?sslMode=REQUIRED",
      "jdbc:mysql://fe:9030/db?trustCertificateKeyStoreUrl=file:/etc/ssl/certs/ts" +
        "&trustCertificateKeyStoreType=JKS&trustCertificateKeyStorePassword=secret")
      .foreach { url =>
        StarRocksConnectionProvider.validateConnectionOptions(url, Seq.empty, Some("starrocks"))
      }
    // the GSSAPI service principal override for the kerberos path
    StarRocksConnectionProvider.validateConnectionOptions(
      "jdbc:mariadb://fe:9030/db?servicePrincipalName=starrocks/fe@REALM",
      Seq.empty,
      Some("starrocks"))
  }

  test("options outside the allow-list are refused: reconnect, failover, config profiles") {
    val multiHost = intercept[KyuubiSQLException](
      StarRocksConnectionProvider.validateConnectionOptions(
        "jdbc:mysql://fe1:9030,fe2:9030/db",
        Seq.empty))
    assert(multiHost.getMessage.contains("host[:port]"))
    val addressElement = intercept[KyuubiSQLException](
      StarRocksConnectionProvider.validateConnectionOptions(
        "jdbc:mysql://address=(host=fe,port=9030)(type=MASTER)/db",
        Seq.empty))
    assert(addressElement.getMessage.contains("host[:port]"))
    Seq(
      "jdbc:mysql://fe:9030/db?autoReconnect=true",
      "jdbc:mysql://fe:9030/db?autoReconnect%3Dtrue",
      "jdbc:mysql://fe:9030/db?dnsSrv=true",
      "jdbc:mysql://fe:9030/db?useConfigs=coldFusion",
      "jdbc:mysql://fe:9030/db?maxJoinSize=10").foreach { url =>
      val e =
        intercept[KyuubiSQLException](
          StarRocksConnectionProvider.validateConnectionOptions(url, Seq.empty))
      assert(e.getMessage.contains("allow-list"), url)
    }
    val wrongScheme = intercept[KyuubiSQLException](
      StarRocksConnectionProvider.validateConnectionOptions("jdbc:hive2://fe:10000", Seq.empty))
    assert(wrongScheme.getMessage.contains("must start with"))
    Seq(
      "autoReconnect=true",
      "dnsSrv=yes",
      "useConfigs=clusterBase",
      "fetchSize=100;autoReconnect=true").foreach { entry =>
      val e = intercept[KyuubiSQLException](
        StarRocksConnectionProvider.validateConnectionOptions(
          "jdbc:mysql://fe:9030/db",
          Seq("useSSL=false", entry)))
      assert(e.getMessage.contains("allow-list"), entry)
    }
    // the allow-list refuses unknown keys regardless of their value
    StarRocksConnectionProvider.validateConnectionOptions(
      "jdbc:mysql://fe:9030/db",
      Seq("useSSL=false", "socketTimeout=60000"))
  }

  test("a URL without the database segment keeps its authority") {
    // Connector/J makes /database optional: the authority ends at the first of '/' and '?'
    StarRocksConnectionProvider.validateConnectionOptions(
      "jdbc:mysql://fe:9030?sslMode=REQUIRED",
      Seq.empty)
    val e = intercept[KyuubiSQLException](
      StarRocksConnectionProvider.validateConnectionOptions(
        "jdbc:mysql://fe1:9030,fe2:9030?sslMode=REQUIRED",
        Seq.empty))
    assert(e.getMessage.contains("host[:port]"))
  }

  test("an encoded ampersand inside a value does not split the query") {
    // the connector splits the raw query before decoding, so a %-encoded "&" belongs to
    // the value; the old whole-URL decode turned it into a phantom autoReconnect option
    StarRocksConnectionProvider.validateConnectionOptions(
      "jdbc:mysql://fe:9030/db?trustStorePassword=secret%26more&sslMode=REQUIRED",
      Seq.empty)
    // a %-encoded option KEY is still decoded and checked
    val e = intercept[KyuubiSQLException](
      StarRocksConnectionProvider.validateConnectionOptions(
        "jdbc:mysql://fe:9030/db?%61utoReconnect=true",
        Seq.empty))
    assert(e.getMessage.contains("autoReconnect"))
  }

  test("bootstrap connection options are validated only when impersonation is enabled") {
    val badUrl = "jdbc:mysql://127.0.0.1:1/db?autoReconnect=true"
    val provider = new StarRocksConnectionProvider
    // flag off: the operator picked the provider without the impersonation contract,
    // the option is none of this feature's business - validation must not reject it
    val off = KyuubiConf(false)
      .set(ENGINE_JDBC_CONNECTION_URL, badUrl)
      .set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, false)
    // reaching DriverManager (plain SQLException) proves validation did not fire
    val sql = intercept[java.sql.SQLException](provider.getBootstrapConnection(off))
    assert(!sql.getMessage.contains("allow-list"))
    // flag on: the same URL fails the engine at startup
    val on = KyuubiConf(false)
      .set(ENGINE_JDBC_CONNECTION_URL, badUrl)
      .set(ENGINE_JDBC_STARROCKS_IMPERSONATION_ENABLED, true)
    val e = intercept[KyuubiSQLException](provider.getBootstrapConnection(on))
    assert(e.getMessage.contains("allow-list"))
  }
}
