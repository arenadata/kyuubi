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
import org.apache.kyuubi.config.KyuubiConf.ENGINE_JDBC_CONNECTION_URL

/**
 * A third-party provider written against the original one-arg hook: it overrides nothing
 * but `getConnection(kyuubiConf)` and must keep working under the bootstrap-aware
 * two-arg dispatch, with exactly one call per getConnection and no recursion.
 */
class LegacyOneArgProvider extends JdbcConnectionProvider {
  override val driverClass: String = "com.example.legacy.LegacyDriver"
  val sentinel: Connection = mock(classOf[Connection])
  var oneArgCalls: Int = 0

  override def getConnection(kyuubiConf: KyuubiConf): Connection = {
    oneArgCalls += 1
    sentinel
  }
}

class JdbcConnectionProviderSuite extends KyuubiFunSuite {

  test("a legacy one-arg provider receives both two-arg dispatches exactly once") {
    val provider = new LegacyOneArgProvider
    val conf = KyuubiConf(false).set(ENGINE_JDBC_CONNECTION_URL, "jdbc:hive2://engine:10009")

    assert(provider.getConnection(conf, bootstrap = false) eq provider.sentinel)
    assert(provider.oneArgCalls === 1)

    assert(provider.getConnection(conf, bootstrap = true) eq provider.sentinel)
    assert(provider.oneArgCalls === 2)
  }
}
