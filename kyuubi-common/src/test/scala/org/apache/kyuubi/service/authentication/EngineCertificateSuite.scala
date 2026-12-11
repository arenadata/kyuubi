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

package org.apache.kyuubi.service.authentication

import java.net.InetAddress
import javax.net.ssl.{SSLContext, SSLException, SSLSocket}

import org.apache.kyuubi.KyuubiFunSuite

class EngineCertificateSuite extends KyuubiFunSuite {

  private val localhost = InetAddress.getLoopbackAddress

  private def handshake(port: Int, fingerprint: String): Unit = {
    val context = SSLContext.getInstance("TLS")
    context.init(null, Array(EngineCertificate.trustManager(fingerprint)), null)
    val socket = context.getSocketFactory.createSocket(localhost, port).asInstanceOf[SSLSocket]
    try socket.startHandshake()
    finally socket.close()
  }

  test("only the certificate with the expected fingerprint is trusted") {
    val certificate = EngineCertificate.generate()
    val serverContext = SSLContext.getInstance("TLS")
    serverContext.init(certificate.keyManagerFactory.getKeyManagers, null, null)
    val serverSocket = serverContext.getServerSocketFactory.createServerSocket(0, -1, localhost)
    val server = new Thread(() => {
      while (!serverSocket.isClosed) {
        try {
          val socket = serverSocket.accept()
          try socket.getInputStream.read()
          finally socket.close()
        } catch {
          case _: java.io.IOException => // the client refused the certificate, or the test is over
        }
      }
    })
    server.start()
    try {
      handshake(serverSocket.getLocalPort, certificate.fingerprint)
      val e = intercept[SSLException] {
        handshake(serverSocket.getLocalPort, EngineCertificate.generate().fingerprint)
      }
      assert(e.getMessage.contains("not the one published in service discovery"))
    } finally {
      serverSocket.close()
      server.join()
    }
  }
}
