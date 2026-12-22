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

import java.net.URL

import org.apache.hadoop.conf.Configuration
// scalastyle:off
import org.scalatest.funsuite.AnyFunSuite

class RangerSparkConfigSuite extends AnyFunSuite {
  // scalastyle:on

  private val missing = new ClassLoader(null) {}

  test("missing security configuration skips optional tokens") {
    assert(RangerSparkConfig.forTokens(missing).isEmpty)
  }

  test("missing security configuration prevents both attempts to initialize the extension") {
    (1 to 2).foreach { _ =>
      val error = intercept[IllegalStateException] {
        RangerSparkConfig.initializePlugin(missing)
      }
      assert(error.getMessage.contains("RangerSparkExtension"))
      assert(error.getMessage.contains("ranger-spark-security.xml"))
    }
  }

  test("legacy security XML is not considered for tokens or authorization") {
    var legacyLookups = 0
    val legacyOnly = new ClassLoader(null) {
      override def getResource(name: String): URL = {
        if (name.contains("xasecure")) legacyLookups += 1
        null
      }
    }
    assert(RangerSparkConfig.forTokens(legacyOnly).isEmpty)
    val error = intercept[IllegalStateException] {
      RangerSparkConfig.initializePlugin(legacyOnly)
    }
    assert(error.getMessage.contains("ranger-spark-security.xml"))
    assert(legacyLookups == 0)
  }

  test("authorization requires a nonempty Ranger Admin URL and a service name") {
    val conf = new Configuration(false)
    val key = "ranger.plugin.spark.policy.rest.url"
    Seq("", "   ", " , , ").foreach { value =>
      conf.set(key, value)
      val error = intercept[IllegalArgumentException] {
        RangerSparkConfig.validateSettings(conf, "spark")
      }
      assert(error.getMessage.contains(key))
    }
    conf.set(key, "http://admin1:6080,http://admin2:6080")
    val error = intercept[IllegalArgumentException] {
      RangerSparkConfig.validateSettings(conf, null)
    }
    assert(error.getMessage.contains("ranger.plugin.spark.service.name"))
    RangerSparkConfig.validateSettings(conf, "spark")
  }

  test("a security resource that cannot be opened is not a valid configuration") {
    val unreadable = new ClassLoader(null) {
      override def getResource(name: String): URL =
        new URL("file:/nonexistent/kyuubi-test/ranger-spark-security.xml")
    }
    assert(RangerSparkConfig.forTokens(unreadable).isEmpty)
    val error = intercept[IllegalStateException] {
      RangerSparkConfig.initializePlugin(unreadable)
    }
    assert(error.getCause.isInstanceOf[java.io.IOException])
  }

  test("class initialization failures skip tokens but never skip authorization") {
    Seq(new ExceptionInInitializerError("first attempt"), new NoClassDefFoundError("retry"))
      .foreach { failure =>
        val broken = new ClassLoader(null) {
          override def getResource(name: String): URL = throw failure
        }
        assert(RangerSparkConfig.forTokens(broken).isEmpty)
        val error = intercept[IllegalStateException] {
          RangerSparkConfig.initializePlugin(broken)
        }
        assert(error.getCause eq failure)
        assert(error.getMessage.contains("RangerSparkExtension"))
      }
  }

  test("security configuration is usable for token discovery without an audit XML") {
    val conf = RangerSparkConfig.forTokens().get
    assert(conf.get("ranger.plugin.spark.service.name") === "hive_jenkins")
    assert(conf.get("ranger.plugin.spark.policy.rest.url") === "localhost_dummy:12345")
  }
}
