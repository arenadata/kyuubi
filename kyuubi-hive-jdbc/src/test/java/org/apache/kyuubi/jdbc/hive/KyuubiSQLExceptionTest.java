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

package org.apache.kyuubi.jdbc.hive;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.security.cert.CertPathValidatorException;
import java.security.cert.CertificateExpiredException;
import org.junit.Test;

public class KyuubiSQLExceptionTest {

  @Test
  public void testToCauseKeepsTheChain() {
    Throwable server =
        new IOException("TLS handshake failed", new IllegalArgumentException("bad input"));
    Throwable cause = KyuubiSQLException.toCause(KyuubiSQLException.toString(server));
    assertTrue(cause instanceof IOException);
    assertEquals("TLS handshake failed", cause.getMessage());
    assertTrue(cause.getCause() instanceof IllegalArgumentException);
    assertEquals("bad input", cause.getCause().getMessage());
  }

  @Test
  public void testToCauseWithAnExceptionWhoseConstructorSetsTheCause() {
    // what the JDK reports for an expired TLS certificate
    Throwable server =
        new IOException(
            "TLS handshake with engine host:1 failed: the engine certificate has expired",
            new CertPathValidatorException(
                "validity check failed", new CertificateExpiredException("NotAfter: then")));
    Throwable cause = KyuubiSQLException.toCause(KyuubiSQLException.toString(server));
    assertEquals(
        "TLS handshake with engine host:1 failed: the engine certificate has expired",
        cause.getMessage());
    Throwable validator = cause.getCause();
    assertEquals(
        CertPathValidatorException.class.getName() + ":validity check failed",
        validator.getMessage());
    assertTrue(validator.getCause() instanceof CertificateExpiredException);
    assertEquals("NotAfter: then", validator.getCause().getMessage());
  }
}
