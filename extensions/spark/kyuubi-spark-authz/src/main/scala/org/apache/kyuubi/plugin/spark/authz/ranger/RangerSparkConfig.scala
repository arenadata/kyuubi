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

import java.io.File

import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.ranger.authorization.hadoop.config.{RangerConfiguration, RangerPluginConfig}
import org.slf4j.LoggerFactory

private[ranger] object RangerSparkConfig {
  private val LOG = LoggerFactory.getLogger(getClass)
  private val securityFile = "ranger-spark-security.xml"
  private val adminUrl = "ranger.plugin.spark.policy.rest.url"

  // Match RangerConfiguration's class loader and working-directory fallback.
  private def securityResource(loader: ClassLoader): Option[java.net.URL] = {
    Option(loader.getResource(securityFile))
      .orElse(Option(loader.getResource("/" + securityFile)))
      .orElse {
        val file = new File(securityFile)
        if (file.isFile) Some(file.toURI.toURL) else None
      }
  }

  // Token discovery runs before SparkSession creation, even without RangerSparkExtension.
  // Read a separate configuration so a failed lookup cannot break plugin initialization.
  def forTokens(loader: ClassLoader): Option[Configuration] = {
    try {
      securityResource(loader) match {
        case None =>
          LOG.warn(s"Skipping delegation token retrieval: $securityFile not found")
          None
        case Some(resource) =>
          resource.openStream().close()
          Some(new RangerPluginConfig("spark", null, "sparkSql", null, null, null))
      }
    } catch {
      case NonFatal(e) => skipTokens(e)
      case e: LinkageError => skipTokens(e)
    }
  }

  def forTokens(): Option[Configuration] = forTokens(classOf[RangerConfiguration].getClassLoader)

  private def skipTokens(cause: Throwable): Option[Configuration] = {
    LOG.warn(s"Skipping Ranger and Solr delegation tokens: cannot load $securityFile", cause)
    None
  }

  def initializePlugin(): Unit = initializePlugin(classOf[RangerConfiguration].getClassLoader)

  private[ranger] def validateSettings(conf: Configuration, serviceName: String): Unit = {
    if (conf.getTrimmedStrings(adminUrl).forall(_.isEmpty)) {
      throw new IllegalArgumentException(s"Missing $adminUrl")
    }
    if (Option(serviceName).forall(_.trim.isEmpty)) {
      throw new IllegalArgumentException("Missing ranger.plugin.spark.service.name")
    }
  }

  def initializePlugin(loader: ClassLoader): Unit = {
    try {
      val resource = securityResource(loader)
        .getOrElse(throw new IllegalStateException(s"Missing $securityFile"))
      resource.openStream().close()
      validateSettings(SparkRangerAdminPlugin.getRangerConf, SparkRangerAdminPlugin.getServiceName)
      SparkRangerAdminPlugin.initialize()
    } catch {
      case NonFatal(e) => throw initializationError(e)
      case e: LinkageError => throw initializationError(e)
    }
  }

  private def initializationError(cause: Throwable): IllegalStateException =
    new IllegalStateException(
      s"Cannot initialize RangerSparkExtension. Check $securityFile: " +
        Option(cause.getMessage).getOrElse(cause.toString),
      cause)
}
