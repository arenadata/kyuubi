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

import org.apache.kyuubi.config.KyuubiConf

/**
 * A capability hook for providers whose engine startup connection differs from a client
 * session one: [[AbstractConnectionProvider.createBootstrap]] calls it for the
 * `kyuubi.engine.jdbc.initialize.sql` of a starting engine, while client sessions keep
 * coming through the regular one-arg [[JdbcConnectionProvider.getConnection]], whose
 * contract stays one-arg. Providers without this capability serve the bootstrap with their
 * regular connection too.
 */
trait BootstrapConnectionProvider extends JdbcConnectionProvider {

  /** @return the connection the starting engine runs its bootstrap SQL with */
  def getBootstrapConnection(kyuubiConf: KyuubiConf): Connection
}
