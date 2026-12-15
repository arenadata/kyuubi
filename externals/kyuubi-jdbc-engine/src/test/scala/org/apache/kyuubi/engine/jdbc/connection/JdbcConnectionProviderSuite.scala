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

import java.sql.Connection

import org.mockito.Mockito.mock

import org.apache.kyuubi.KyuubiFunSuite
import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiConf.ENGINE_JDBC_DRIVER_CLASS

/**
 * A third-party provider written against the original one-arg hook: it overrides nothing
 * but `getConnection(kyuubiConf)`, and the factory dispatch must serve it with exactly one
 * call per connection, session and bootstrap alike, with no recursion.
 */
class LegacyOneArgProvider extends JdbcConnectionProvider {
  override val driverClass: String = "org.apache.kyuubi.jdbc.KyuubiHiveDriver"
  val sentinel: Connection = mock(classOf[Connection])
  var oneArgCalls: Int = 0

  override def getConnection(kyuubiConf: KyuubiConf): Connection = {
    oneArgCalls += 1
    sentinel
  }
}

class BootstrapAwareProvider extends LegacyOneArgProvider with BootstrapConnectionProvider {
  var bootstrapCalls: Int = 0

  override def getBootstrapConnection(kyuubiConf: KyuubiConf): Connection = {
    bootstrapCalls += 1
    sentinel
  }
}

class JdbcConnectionProviderSuite extends KyuubiFunSuite {

  private def registry(all: JdbcConnectionProvider*): AbstractConnectionProvider =
    new AbstractConnectionProvider {
      override def loadProviders(): Seq[JdbcConnectionProvider] = all
    }

  private def conf: KyuubiConf =
    KyuubiConf(false).set(
      ENGINE_JDBC_DRIVER_CLASS,
      "org.apache.kyuubi.jdbc.KyuubiHiveDriver")

  test("create dispatches a session to the one-arg hook") {
    val provider = new LegacyOneArgProvider
    assert(registry(provider).create(conf) eq provider.sentinel)
    assert(provider.oneArgCalls === 1)
  }

  test("createBootstrap falls back to the one-arg hook without the capability") {
    val provider = new LegacyOneArgProvider
    assert(registry(provider).createBootstrap(conf) eq provider.sentinel)
    assert(provider.oneArgCalls === 1)
  }

  test("createBootstrap uses the named bootstrap hook when the provider has it") {
    val provider = new BootstrapAwareProvider
    assert(registry(provider).createBootstrap(conf) eq provider.sentinel)
    assert(provider.bootstrapCalls === 1)
    assert(provider.oneArgCalls === 0)
  }

  test("create never calls the bootstrap hook") {
    val provider = new BootstrapAwareProvider
    assert(registry(provider).create(conf) eq provider.sentinel)
    assert(provider.oneArgCalls === 1)
    assert(provider.bootstrapCalls === 0)
  }

  test("password parameters are masked in the logged URL") {
    assert(JdbcConnectionProvider.redactedUrl("jdbc:mysql://fe:9030/db") ===
      "jdbc:mysql://fe:9030/db")
    assert(JdbcConnectionProvider.redactedUrl(
      "jdbc:mysql://fe:9030/db?trustStorePassword=secret&sslMode=REQUIRED") ===
      "jdbc:mysql://fe:9030/db?trustStorePassword=***&sslMode=REQUIRED")
    assert(JdbcConnectionProvider.redactedUrl(
      "jdbc:mysql://fe:9030/db?sslMode=REQUIRED") ===
      "jdbc:mysql://fe:9030/db?sslMode=REQUIRED")
    // a %-encoded parameter name must not escape the mask (the validator accepts it decoded)
    assert(JdbcConnectionProvider.redactedUrl(
      "jdbc:mysql://fe:9030/db?trustStoreP%61ssword=secret") ===
      "jdbc:mysql://fe:9030/db?trustStoreP%61ssword=***")
  }

  test("credentials in the URL authority are masked, query identities are not") {
    assert(JdbcConnectionProvider.redactedUrl(
      "jdbc:mysql://user:secret@fe:9030/db") ===
      "jdbc:mysql://***@fe:9030/db")
    assert(JdbcConnectionProvider.redactedUrl(
      "jdbc:mariadb://user:secret@fe:9030/db?sslMode=VERIFY_IDENTITY") ===
      "jdbc:mariadb://***@fe:9030/db?sslMode=VERIFY_IDENTITY")
    // a user@realm shape inside the query is not a secret: only the authority is masked
    assert(JdbcConnectionProvider.redactedUrl(
      "jdbc:mariadb://fe:9030/db?servicePrincipalName=starrocks/fe@REALM") ===
      "jdbc:mariadb://fe:9030/db?servicePrincipalName=starrocks/fe@REALM")
    // an authority without credentials stays untouched
    assert(JdbcConnectionProvider.redactedUrl(
      "jdbc:mysql://fe:9030/db?sslMode=REQUIRED") ===
      "jdbc:mysql://fe:9030/db?sslMode=REQUIRED")
  }
}
