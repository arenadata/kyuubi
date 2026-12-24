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

package org.apache.kyuubi.plugin.spark.authz.ranger

import org.apache.ranger.audit.provider.AuditHandler
import org.apache.spark.sql.SparkSession
// scalastyle:off
import org.scalatest.funsuite.AnyFunSuite

class RangerAuditLifecycleSuite extends AnyFunSuite {
  // scalastyle:on

  test("sessions share one audit provider and a new SparkContext gets a live provider") {
    def runApplication(): AuditHandler = {
      val spark = SparkSession.builder()
        .master("local[1]")
        .appName("RangerAuditLifecycleSuite")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.catalogImplementation", "in-memory")
        .withExtensions(new RangerSparkExtension)
        .getOrCreate()
      try {
        spark.sql("SELECT 1").collect()
        val factory = SparkRangerAdminPlugin.getAuditProviderFactory
        val provider = factory.getAuditProvider
        spark.newSession().sql("SELECT 2").collect()
        assert(factory.getAuditProvider eq provider)
        provider
      } finally {
        spark.stop()
      }
    }

    val first = runApplication()
    assert(!(runApplication() eq first))
  }
}
