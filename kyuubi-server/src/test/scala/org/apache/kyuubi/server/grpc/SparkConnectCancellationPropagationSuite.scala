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

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import scala.util.control.NonFatal

import io.grpc.{Context, Contexts, ManagedChannel, ManagedChannelBuilder, Metadata, Server, ServerCall, ServerCallHandler, ServerInterceptor, Status}
import io.grpc.netty.NettyServerBuilder
import io.grpc.stub.{ServerCallStreamObserver, StreamObserver}

import org.apache.kyuubi.KyuubiFunSuite
import org.apache.kyuubi.shaded.spark.connect.proto.{ExecutePlanRequest, ExecutePlanResponse, SparkConnectServiceGrpc}

/**
 * Pins the gRPC-level cancellation propagation the Connect forwarding relies on: the engine
 * call is created on the RPC handler thread inside the inbound call's derived context, so
 * cancelling that context cancels the call to the engine even though a cancel handler is
 * installed on the response observer, which only suppresses the on-cancel exception thrown
 * by onNext.
 */
class SparkConnectCancellationPropagationSuite extends KyuubiFunSuite {

  private val derivingInterceptor = new ServerInterceptor {
    override def interceptCall[ReqT, RespT](
        call: ServerCall[ReqT, RespT],
        headers: Metadata,
        next: ServerCallHandler[ReqT, RespT]): ServerCall.Listener[ReqT] = {
      val derived = Context.current().withValue(SparkConnectAuthInterceptor.USER_KEY, "john")
      Contexts.interceptCall(derived, call, headers, next)
    }
  }

  /** The engine side: a cancel handler like the Connect forwarding installs, one batch. */
  private class FakeEngine(cancelSeen: CountDownLatch)
    extends SparkConnectServiceGrpc.SparkConnectServiceImplBase {
    override def executePlan(
        request: ExecutePlanRequest,
        responseObserver: StreamObserver[ExecutePlanResponse]): Unit = {
      responseObserver match {
        case serverCall: ServerCallStreamObserver[_] =>
          serverCall.setOnCancelHandler(() => cancelSeen.countDown())
        case _ =>
      }
      responseObserver.onNext(ExecutePlanResponse.getDefaultInstance)
    }
  }

  /** The client side: receives one batch, then records the terminal status. */
  private class ClientObserver(responseSeen: CountDownLatch, terminal: CountDownLatch)
    extends StreamObserver[ExecutePlanResponse] {
    @volatile var terminalCode: Status.Code = Status.Code.UNKNOWN
    override def onNext(value: ExecutePlanResponse): Unit = responseSeen.countDown()
    override def onError(t: Throwable): Unit = {
      terminalCode = Status.fromThrowable(t).getCode
      terminal.countDown()
    }
    override def onCompleted(): Unit = {
      terminalCode = Status.Code.OK
      terminal.countDown()
    }
  }

  /**
   * Drives one call: attach a cancellable context (the inbound RPC context the server hands
   * to the handler), create the engine call on this thread like executePlan does, wait for
   * the first delivered batch, then cancel the context the way ServerImpl does on client
   * cancel. Returns the client observer with the terminal status.
   */
  private def runAndCancel(
      stub: SparkConnectServiceGrpc.SparkConnectServiceStub)
      : ClientObserver = {
    val inbound = Context.current().withCancellation()
    val previous = inbound.attach()
    val responseSeen = new CountDownLatch(1)
    val terminal = new CountDownLatch(1)
    val observer = new ClientObserver(responseSeen, terminal)
    try {
      stub.executePlan(ExecutePlanRequest.newBuilder().build(), observer)
    } finally {
      inbound.detach(previous)
    }
    // The RPC is live, one batch delivered and the call mid-stream.
    assert(responseSeen.await(10, TimeUnit.SECONDS), "the first response was not delivered")
    inbound.cancel(new Exception("client cancelled"))
    assert(terminal.await(10, TimeUnit.SECONDS), "the call did not reach a terminal state")
    observer
  }

  test("client cancel cancels an engine call created in the inbound context") {
    val engineCancelSeen = new CountDownLatch(1)
    val server: Server = NettyServerBuilder.forPort(0)
      .intercept(derivingInterceptor)
      .addService(new FakeEngine(engineCancelSeen))
      .build()
      .start()
    var channel: ManagedChannel = null
    try {
      channel = ManagedChannelBuilder.forAddress("localhost", server.getPort)
        .usePlaintext()
        .build()
      val observer = runAndCancel(SparkConnectServiceGrpc.newStub(channel))

      // The fake engine sees the cancellation although its observer has a cancel handler
      // installed, and the client call ends CANCELLED.
      assert(engineCancelSeen.await(10, TimeUnit.SECONDS), "engine did not see the cancellation")
      assert(
        observer.terminalCode === Status.Code.CANCELLED,
        s"expected CANCELLED, got ${observer.terminalCode}")
    } finally {
      Option(channel).foreach(_.shutdownNow())
      server.shutdownNow()
    }
  }

  test("client cancel propagates through the proxy forward to the engine call") {
    val engineCancelSeen = new CountDownLatch(1)
    val engineServer: Server = NettyServerBuilder.forPort(0)
      .addService(new FakeEngine(engineCancelSeen))
      .build()
      .start()
    val engineChannel = ManagedChannelBuilder
      .forAddress("localhost", engineServer.getPort)
      .usePlaintext()
      .build()
    val engineStub = SparkConnectServiceGrpc.newStub(engineChannel)
    // The hold release bookkeeping of the forwarding path: incremented when the proxy
    // forwards, decremented exactly once on any terminal path including a client cancel.
    val holdReleased = new CountDownLatch(1)
    val proxyService = new SparkConnectServiceGrpc.SparkConnectServiceImplBase {
      override def executePlan(
          request: ExecutePlanRequest,
          responseObserver: StreamObserver[ExecutePlanResponse]): Unit = {
        val released = new AtomicBoolean(false)
        def release(): Unit =
          if (released.compareAndSet(false, true)) holdReleased.countDown()
        responseObserver match {
          case serverCall: ServerCallStreamObserver[_] =>
            serverCall.setOnCancelHandler(() => release())
          case _ =>
        }
        // The engine call is created synchronously on this RPC handler thread, under the
        // derived inbound context, exactly like the Connect frontend forwards.
        engineStub.executePlan(
          request,
          new StreamObserver[ExecutePlanResponse] {
            override def onNext(value: ExecutePlanResponse): Unit = {
              try {
                responseObserver.onNext(value)
              } catch {
                case NonFatal(_) => release()
              }
            }
            override def onError(t: Throwable): Unit = {
              try {
                responseObserver.onError(t)
              } finally {
                release()
              }
            }
            override def onCompleted(): Unit = {
              try {
                responseObserver.onCompleted()
              } finally {
                release()
              }
            }
          })
      }
    }
    val proxyServer: Server = NettyServerBuilder.forPort(0)
      .intercept(derivingInterceptor)
      .addService(proxyService)
      .build()
      .start()
    var clientChannel: ManagedChannel = null
    try {
      clientChannel = ManagedChannelBuilder.forAddress("localhost", proxyServer.getPort)
        .usePlaintext()
        .build()
      val observer = runAndCancel(SparkConnectServiceGrpc.newStub(clientChannel))

      // The cancel traversed client -> proxy ServerImpl -> derived context -> engine call:
      // the engine's cancel handler fired, the proxy hold was released, and the client
      // ended CANCELLED.
      assert(engineCancelSeen.await(10, TimeUnit.SECONDS), "engine did not see the cancellation")
      assert(holdReleased.await(10, TimeUnit.SECONDS), "the proxy hold was not released")
      assert(
        observer.terminalCode === Status.Code.CANCELLED,
        s"expected CANCELLED, got ${observer.terminalCode}")
    } finally {
      Option(clientChannel).foreach(_.shutdownNow())
      engineChannel.shutdownNow()
      proxyServer.shutdownNow()
      engineServer.shutdownNow()
    }
  }
}
