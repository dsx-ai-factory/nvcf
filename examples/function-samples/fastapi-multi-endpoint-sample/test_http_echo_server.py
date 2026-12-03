# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Request limits for the echo sample. Run with:
#   pip install -r requirements.txt "httpx<0.28" pytest && python3 -m pytest test_http_echo_server.py

import os
import sys

from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import http_echo_server as server  # noqa: E402

client = TestClient(server.app)


def test_small_echo_still_works():
    r = client.post("/echo", json={"message": "hi", "repeats": 3, "delay": 0})
    assert r.status_code == 200
    assert r.json() == "hihihi"


def test_streamed_echo_still_works():
    r = client.post("/echo", json={"message": "hi", "repeats": 2, "delay": 0, "stream": True})
    assert r.status_code == 200
    assert r.text == "data: hi\n\ndata: hi\n\n"


def test_huge_repeats_rejected_before_allocation():
    r = client.post("/echo", json={"message": "x", "repeats": 10**12, "delay": 0})
    assert r.status_code == 422


def test_response_size_bounded_by_message_times_repeats():
    message = "x" * 1024
    repeats = server.MAX_RESPONSE_BYTES // len(message) + 1
    assert repeats <= server.MAX_REPEATS
    r = client.post("/echo", json={"message": message, "repeats": repeats, "delay": 0})
    assert r.status_code == 422


def test_response_size_counts_json_escaping():
    # Each NUL is one byte in the request but six in the JSON response.
    message = "\u0000" * 1024
    repeats = server.MAX_RESPONSE_BYTES // len(message)
    assert repeats <= server.MAX_REPEATS
    r = client.post("/echo", json={"message": message, "repeats": repeats, "delay": 0})
    assert r.status_code == 422


def test_negative_and_huge_delay_rejected():
    assert client.post("/echo", json={"message": "x", "delay": -1}).status_code == 422
    assert client.post("/echo", json={"message": "x", "delay": 10**9}).status_code == 422


def test_stream_duration_bounded():
    with client.stream("POST", "/echo", json={
        "message": "x", "repeats": server.MAX_REPEATS, "delay": server.MAX_DELAY_SECONDS, "stream": True,
    }) as r:
        assert r.status_code == 422
