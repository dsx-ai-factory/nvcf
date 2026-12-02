# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Request limits for the gRPC echo server. Generates the stubs from echo.proto
# into a temporary directory and serves the Echo servicer in process. Run with:
#   pip install -r ../requirements.txt pytest && python3 -m pytest test_grpc_echo_server.py

import os
import sys
import tempfile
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
