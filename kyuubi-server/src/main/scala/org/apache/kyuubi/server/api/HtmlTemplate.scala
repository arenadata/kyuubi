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

package org.apache.kyuubi.server.api

import java.io.{StringReader, StringWriter}
import java.nio.charset.StandardCharsets

import scala.collection.JavaConverters._

import com.github.mustachejava.{DefaultMustacheFactory, Mustache}

import org.apache.kyuubi.server.api.HtmlTemplate.Html

/**
 * A Mustache HTML template. A {{name}} placeholder is replaced with the escaped text given for
 * it, a {{{name}}} placeholder with the markup of an [[Html]] value, e.g. another template.
 */
private[api] class HtmlTemplate private (template: Mustache) {

  def render(values: (String, AnyRef)*): Html = {
    val writer = new StringWriter()
    template.execute(writer, values.toMap.asJava).flush()
    new Html(writer.toString)
  }
}

private[api] object HtmlTemplate {

  /** Markup that is safe to put into a page, rendered from a template. */
  final class Html private[HtmlTemplate] (val markup: String) {
    override def toString: String = markup
  }

  private val factory = new DefaultMustacheFactory()

  private val LICENSE_COMMENT = """(?s)\A\s*<!--.*?-->""".r

  /**
   * Loads a template from the class path. The license comment the file starts with is not a part
   * of the template.
   *
   * @param resource the name of the template file relative to this package
   */
  def apply(resource: String): HtmlTemplate = {
    val in = Option(classOf[HtmlTemplate].getResourceAsStream(resource)).getOrElse(
      throw new IllegalStateException(s"The HTML template $resource is not on the class path"))
    val source =
      try new String(in.readAllBytes(), StandardCharsets.UTF_8)
      finally in.close()
    compile(resource, LICENSE_COMMENT.replaceFirstIn(source, "").trim)
  }

  /** Compiles the markup of a template, named by `name` in error messages. */
  def compile(name: String, markup: String): HtmlTemplate =
    new HtmlTemplate(factory.compile(new StringReader(markup), name))
}
