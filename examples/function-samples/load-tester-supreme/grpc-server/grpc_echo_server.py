# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import os
import time
from concurrent import futures
import logging
import threading
import grpc
from grpc_health.v1 import health
from grpc_health.v1 import health_pb2
from grpc_health.v1 import health_pb2_grpc
from grpc_reflection.v1alpha import reflection
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.instrumentation.grpc import GrpcInstrumentorClient

import echo_pb2
import echo_pb2_grpc


def _toggle_health(health_servicer: health.HealthServicer, service: str):
    next_status = health_pb2.HealthCheckResponse.SERVING
    while True:
        if next_status == health_pb2.HealthCheckResponse.SERVING:
            next_status = health_pb2.HealthCheckResponse.NOT_SERVING
        else:
            next_status = health_pb2.HealthCheckResponse.SERVING

        health_servicer.set(service, next_status)
        time.sleep(5)


def _configure_health_server(server: grpc.Server):
    health_servicer = health.HealthServicer(
            experimental_non_blocking=True,
            experimental_thread_pool=futures.ThreadPoolExecutor(max_workers=10),
    )
    health_pb2_grpc.add_HealthServicer_to_server(health_servicer, server)

    # Use a daemon thread to toggle health status
    toggle_health_status_thread = threading.Thread(
            target=_toggle_health,
            args=(health_servicer, "helloworld.Greeter"),
            daemon=True,
    )
    toggle_health_status_thread.start()


# Upper bounds on what one request may ask for. Without them a short message
# with a large repeats value makes the server build a reply of many gigabytes
# before gRPC's message size limit is ever checked. Raise them through the
# environment for load tests that need bigger replies.
MAX_REPEATS = int(os.getenv("ECHO_MAX_REPEATS", "100000"))
MAX_DELAY_SECONDS = float(os.getenv("ECHO_MAX_DELAY_SECONDS", "60"))
MAX_RESPONSE_BYTES = int(os.getenv("ECHO_MAX_RESPONSE_BYTES", str(64 * 1024 * 1024)))
# Budget for one streaming call, summed over every request in the stream:
# requested sleep, wall-clock time, and messages received plus sent.
MAX_DURATION_SECONDS = float(os.getenv("ECHO_MAX_DURATION_SECONDS", "600"))
MAX_STREAM_MESSAGES = int(os.getenv("ECHO_MAX_STREAM_MESSAGES", "200000"))


def _limits(request, context):
    delay = float(0.000001 if not request.HasField("delay") else request.delay)
    repeats = int(1 if not request.HasField("repeats") else request.repeats)
    if not 0 <= repeats <= MAX_REPEATS:
        context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"repeats must be between 0 and {MAX_REPEATS}")
    if not 0 <= delay <= MAX_DELAY_SECONDS:
        context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"delay must be between 0 and {MAX_DELAY_SECONDS} seconds")
    if len(request.message.encode()) * repeats > MAX_RESPONSE_BYTES:
        context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"message size times repeats exceeds {MAX_RESPONSE_BYTES} bytes")
    return delay, repeats


class Echo(echo_pb2_grpc.EchoServicer):
    def EchoMessage(self, request, context):
        delay, repeats = _limits(request, context)

        time.sleep(delay)
        return echo_pb2.EchoReply(message=f"{request.message * repeats}")


    def EchoMessageStreaming(self, request_iterator, context):
        deadline = time.monotonic() + MAX_DURATION_SECONDS
        # The checks in _stream_replies run only when a message arrives or is
        # sent. A client that keeps the stream open without sending blocks
        # the request iterator, so a timer also cancels the call shortly
        # after the deadline. The grace second lets those checks report
        # DEADLINE_EXCEEDED when the stream is active.
        timer = threading.Timer(MAX_DURATION_SECONDS + 1.0, context.cancel)
        timer.daemon = True
        timer.start()
        # add_callback returns False when the call has already ended; the
        # timer is then cancelled at once. The finally below also cancels it
        # whenever the handler returns or raises.
        if not context.add_callback(timer.cancel):
            timer.cancel()
        try:
            yield from self._stream_replies(request_iterator, context, deadline)
        finally:
            timer.cancel()

    def _stream_replies(self, request_iterator, context, deadline):
        total_bytes = 0
        total_seconds = 0.0
        messages = 0

        def spend_message():
            # Empty messages with no delay cost nothing above, so the stream
            # is also bounded by message count and by elapsed time.
            nonlocal messages
            messages += 1
            if messages > MAX_STREAM_MESSAGES:
                context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED,
                              f"stream exceeded {MAX_STREAM_MESSAGES} messages")
            if time.monotonic() > deadline:
                context.abort(grpc.StatusCode.DEADLINE_EXCEEDED,
                              f"stream ran longer than {MAX_DURATION_SECONDS} seconds")

        for request in request_iterator:
            spend_message()
            delay, repeats = _limits(request, context)
            total_bytes += len(request.message.encode()) * repeats
            total_seconds += delay * repeats
            if total_bytes > MAX_RESPONSE_BYTES:
                context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED,
                              f"stream would send more than {MAX_RESPONSE_BYTES} bytes")
            if total_seconds > MAX_DURATION_SECONDS:
                context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED,
                              f"stream would run longer than {MAX_DURATION_SECONDS} seconds")

            for _ in range(repeats):
                # Do not sleep past the deadline; spend_message then ends
                # the stream before a late reply is sent.
                time.sleep(min(delay, max(0.0, deadline - time.monotonic())))
                spend_message()
                yield echo_pb2.EchoReply(message=f"{request.message}")


def serve():
    # Set the tracer provider
    trace.set_tracer_provider(TracerProvider())

    # Create an OTLP exporter and specify the endpoint
    otlp_exporter = OTLPSpanExporter(endpoint=os.getenv('NVCF_TRACING_ENDPOINT_HTTP', 'http://localhost:4138/v1/traces'))

    # Add the exporter to the BatchSpanProcessor
    trace.get_tracer_provider().add_span_processor(
        BatchSpanProcessor(otlp_exporter)
    )

    grpc_client_instrumentor = GrpcInstrumentorClient()
    grpc_client_instrumentor.instrument()


    port = "8001"
    thread_count = int(os.getenv('WORKER_COUNT', 500))
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=thread_count))
    echo_pb2_grpc.add_EchoServicer_to_server(Echo(), server)
    server.add_insecure_port("[::]:" + port)
    _configure_health_server(server)
    reflection.enable_server_reflection((
        echo_pb2.DESCRIPTOR.services_by_name['Echo'].full_name,
        reflection.SERVICE_NAME,
    ), server)
    server.start()
    print("Server started, listening on " + port)

    server.wait_for_termination()


if __name__ == "__main__":
    logging.basicConfig()
    serve()
