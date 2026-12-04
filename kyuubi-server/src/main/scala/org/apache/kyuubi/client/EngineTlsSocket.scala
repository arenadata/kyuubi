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

package org.apache.kyuubi.client

import java.io.{BufferedInputStream, BufferedOutputStream, IOException}
import javax.net.ssl.{SSLContext, SSLSocket}

import org.apache.kyuubi.service.authentication.EngineCertificate
import org.apache.kyuubi.shaded.thrift.TConfiguration
import org.apache.kyuubi.shaded.thrift.transport.{TSocket, TTransportException}

/** A connection to the engine whose certificate has the given fingerprint. */
private[client] class EngineTlsSocket(
    conf: TConfiguration,
    host: String,
    port: Int,
    socketTimeout: Int,
    connectionTimeout: Int,
    fingerprint: String)
  extends TSocket(conf, host, port, socketTimeout, connectionTimeout) {

  override def open(): Unit = {
    super.open()
    try {
      val context = SSLContext.getInstance("TLS")
      context.init(null, Array(EngineCertificate.trustManager(fingerprint)), null)
      val sslSocket = context.getSocketFactory.createSocket(getSocket, host, port, true)
        .asInstanceOf[SSLSocket]
      sslSocket.setSoTimeout(connectionTimeout)
      sslSocket.startHandshake()
      sslSocket.setSoTimeout(socketTimeout)
      inputStream_ = new BufferedInputStream(sslSocket.getInputStream)
      outputStream_ = new BufferedOutputStream(sslSocket.getOutputStream)
    } catch {
      case e: IOException =>
        close()
        throw new TTransportException(
          TTransportException.NOT_OPEN,
          s"TLS handshake with engine $host:$port failed: ${e.getMessage}",
          e)
    }
  }
}
