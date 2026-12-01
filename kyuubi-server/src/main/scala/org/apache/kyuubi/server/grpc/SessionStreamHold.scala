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

package org.apache.kyuubi.server.grpc

import java.util.concurrent.atomic.AtomicBoolean

import scala.util.control.NonFatal

import io.grpc.stub.{ServerCallStreamObserver, StreamObserver}

import org.apache.kyuubi.Logging

/**
 * Tracks one in-flight Spark Connect response stream against its [[ConnectSession]]: holds
 * the backend session against the idle-timeout checker and counts the stream for the
 * credentials checker. Release is exactly once per terminal state, and the cancel handler
 * must be registered before the RPC method returns.
 */
class SessionStreamHold[T](
    session: ConnectSession,
    delegate: StreamObserver[T]) extends StreamObserver[T] with Logging {

  private val released = new AtomicBoolean(false)

  session.streamCount.incrementAndGet()
  session.kyuubiSession.acquireAccess()

  /** Registers the cancel handler, must run before the RPC method returns. */
  def registerCancelHandler(observer: StreamObserver[_]): Unit = observer match {
    case serverCall: ServerCallStreamObserver[_] =>
      serverCall.setOnCancelHandler(() => release())
    case _ =>
  }

  /** Releases the hold exactly once from any terminal path. */
  def release(): Unit = {
    if (released.compareAndSet(false, true)) {
      session.streamCount.decrementAndGet()
      // A stream can outlast the checker window, so mark the session active on release.
      session.lastActivityTime = System.currentTimeMillis()
      try {
        session.kyuubiSession.releaseAccess()
      } catch {
        case NonFatal(e) =>
          warn(s"Error releasing stream hold for session ${session.connectSessionId}", e)
      }
    }
  }

  override def onNext(value: T): Unit = {
    try {
      delegate.onNext(value)
    } catch {
      case NonFatal(e) =>
        release()
        throw e
    }
  }

  override def onError(t: Throwable): Unit = {
    try {
      delegate.onError(t)
    } finally {
      release()
    }
  }

  override def onCompleted(): Unit = {
    try {
      delegate.onCompleted()
    } finally {
      release()
    }
  }
}

object SessionStreamHold {

  /** Wraps the observer into the hold, registers the cancel handler and forwards the RPC. */
  def apply[T](
      session: ConnectSession,
      responseObserver: StreamObserver[T])(forward: StreamObserver[T] => Unit): Unit = {
    // The constructor took the hold, give it back on any failure before forwarding.
    val hold = new SessionStreamHold(session, responseObserver)
    try {
      hold.registerCancelHandler(responseObserver)
      forward(hold)
    } catch {
      case NonFatal(e) =>
        hold.release()
        throw e
    }
  }
}
