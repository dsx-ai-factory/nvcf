# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Request limits for the gRPC echo server. Generates the stubs from echo.proto
# into a temporary directory and serves the Echo servicer in process. Run with:
#   pip install -r ../requirements.txt pytest && python3 -m pytest test_grpc_echo_server.py

import os
import sys
import tempfile
import threading
import time
from concurrent import futures

import grpc
import pytest
from grpc_tools import protoc

HERE = os.path.dirname(os.path.abspath(__file__))
STUBS = tempfile.mkdtemp()
assert protoc.main(["protoc", f"-I{HERE}", f"--python_out={STUBS}", f"--grpc_python_out={STUBS}",
                    os.path.join(HERE, "echo.proto")]) == 0
sys.path.insert(0, STUBS)
sys.path.insert(0, HERE)

import echo_pb2  # noqa: E402
import echo_pb2_grpc  # noqa: E402
import grpc_echo_server as server  # noqa: E402


@pytest.fixture(scope="module")
def stub():
    srv = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
    echo_pb2_grpc.add_EchoServicer_to_server(server.Echo(), srv)
    port = srv.add_insecure_port("127.0.0.1:0")
    srv.start()
    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    yield echo_pb2_grpc.EchoStub(channel)
    channel.close()
    srv.stop(None)


def test_small_echo_still_works(stub):
    assert stub.EchoMessage(echo_pb2.EchoRequest(message="hi", repeats=3, delay=0)).message == "hihihi"


def test_streaming_still_works(stub):
    replies = list(stub.EchoMessageStreaming(iter([echo_pb2.EchoRequest(message="hi", repeats=2, delay=0)])))
    assert [r.message for r in replies] == ["hi", "hi"]


@pytest.mark.parametrize("request_kwargs", [
    {"message": "x", "repeats": 2147483647, "delay": 0},
    {"message": "x", "repeats": -1, "delay": 0},
    {"message": "x" * 1024, "repeats": server.MAX_RESPONSE_BYTES // 1024 + 1, "delay": 0},
    {"message": "x", "repeats": 1, "delay": 1e9},
])
def test_oversized_requests_rejected(stub, request_kwargs):
    with pytest.raises(grpc.RpcError) as err:
        stub.EchoMessage(echo_pb2.EchoRequest(**request_kwargs))
    assert err.value.code() == grpc.StatusCode.INVALID_ARGUMENT


def test_oversized_streaming_request_rejected(stub):
    with pytest.raises(grpc.RpcError) as err:
        list(stub.EchoMessageStreaming(iter([echo_pb2.EchoRequest(message="x", repeats=2147483647, delay=0)])))
    assert err.value.code() == grpc.StatusCode.INVALID_ARGUMENT


def _stream_code(stub, requests):
    with pytest.raises(grpc.RpcError) as err:
        list(stub.EchoMessageStreaming(iter(requests)))
    return err.value.code()


def test_stream_duration_budget(stub):
    # Each request is within the per-request limits; together they would
    # sleep for days.
    request = echo_pb2.EchoRequest(message="x", repeats=server.MAX_REPEATS, delay=server.MAX_DELAY_SECONDS)
    assert _stream_code(stub, [request]) == grpc.StatusCode.RESOURCE_EXHAUSTED


def test_stream_aggregate_bytes_budget(stub):
    # Many requests each under the reply-size limit add up past it. The
    # budget stops the stream before the first oversized batch is sent.
    message = "x" * (1024 * 1024)
    per_request = server.MAX_RESPONSE_BYTES // len(message)
    requests = [echo_pb2.EchoRequest(message=message, repeats=per_request, delay=0)] * 3
    replies = []
    with pytest.raises(grpc.RpcError) as err:
        for reply in stub.EchoMessageStreaming(iter(requests)):
            replies.append(len(reply.message))
    assert err.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
    assert sum(replies) <= server.MAX_RESPONSE_BYTES


def test_stream_message_count_budget(stub, monkeypatch):
    # Empty messages with no delay spend no byte or sleep budget.
    monkeypatch.setattr(server, "MAX_STREAM_MESSAGES", 50)
    requests = (echo_pb2.EchoRequest(message="", repeats=1, delay=0) for _ in range(10000))
    with pytest.raises(grpc.RpcError) as err:
        list(stub.EchoMessageStreaming(requests))
    assert err.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED


def test_stream_wall_clock_deadline(stub, monkeypatch):
    # A client that keeps sending slowly spends no requested sleep either.
    monkeypatch.setattr(server, "MAX_DURATION_SECONDS", 0.5)

    def slow_requests():
        for _ in range(50):
            time.sleep(0.1)
            yield echo_pb2.EchoRequest(message="", repeats=1, delay=0)

    with pytest.raises(grpc.RpcError) as err:
        list(stub.EchoMessageStreaming(slow_requests()))
    assert err.value.code() == grpc.StatusCode.DEADLINE_EXCEEDED


def test_stream_deadline_ends_an_idle_stream(stub, monkeypatch):
    # A client that sends one request and then holds the stream open
    # without sending blocks the request iterator; the server must still
    # end the call at its deadline and free the worker.
    monkeypatch.setattr(server, "MAX_DURATION_SECONDS", 0.5)
    release = threading.Event()

    def idle_requests():
        yield echo_pb2.EchoRequest(message="", repeats=1, delay=0)
        release.wait(30)

    start = time.monotonic()
    try:
        with pytest.raises(grpc.RpcError):
            list(stub.EchoMessageStreaming(idle_requests(), timeout=20))
    finally:
        release.set()
    assert time.monotonic() - start < 10


def test_stream_delay_does_not_cross_the_deadline(stub, monkeypatch):
    # The requested sleep fits the budget, but the client waits before its
    # second request, so sleeping the full delay would reply after the
    # deadline.
    monkeypatch.setattr(server, "MAX_DURATION_SECONDS", 1.0)

    def requests():
        yield echo_pb2.EchoRequest(message="x", repeats=1, delay=0.1)
        time.sleep(0.7)
        yield echo_pb2.EchoRequest(message="x", repeats=1, delay=0.6)

    replies = []
    with pytest.raises(grpc.RpcError) as err:
        for reply in stub.EchoMessageStreaming(requests()):
            replies.append(reply)
    assert err.value.code() == grpc.StatusCode.DEADLINE_EXCEEDED
    assert len(replies) == 1


class _EndedContext:
    """A servicer context whose call has already ended."""

    def add_callback(self, callback):
        return False

    def cancel(self):
        pass

    def abort(self, code, details):
        raise grpc.RpcError(details)


@pytest.mark.parametrize("requests", [
    [],
    [echo_pb2.EchoRequest(message="hi", repeats=2, delay=0)],
])
def test_stream_timer_is_cancelled_when_the_handler_ends(monkeypatch, requests):
    timers = []

    class RecordingTimer(threading.Timer):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            timers.append(self)

    monkeypatch.setattr(server.threading, "Timer", RecordingTimer)
    replies = list(server.Echo().EchoMessageStreaming(iter(requests), _EndedContext()))
    assert len(replies) == sum(r.repeats for r in requests)
    assert len(timers) == 1
    assert timers[0].finished.is_set(), "stream timer was left running"
