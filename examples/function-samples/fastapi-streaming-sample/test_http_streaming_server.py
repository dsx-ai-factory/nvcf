# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Request limits for the streaming sample. Run with:
#   pip install -r requirements.txt "httpx<0.28" pytest && python3 -m pytest test_http_streaming_server.py

import os
import sys

from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import http_streaming_server as server  # noqa: E402

client = TestClient(server.app)


def test_small_stream_still_works():
    r = client.post("/streaming_echo", json={"message": "a b", "repeats": 2, "delay": 0})
    assert r.status_code == 200
    assert r.text == "data: a\n\ndata: b\n\ndata: a\n\ndata: b\n\n"


def test_unbounded_repeats_rejected():
    with client.stream("POST", "/streaming_echo", json={"message": "x", "repeats": 2147483647, "delay": 0}) as r:
        assert r.status_code == 422


def test_chunk_count_bounded_by_words_times_repeats():
    message = " ".join(["w"] * 10)
    repeats = server.MAX_REPEATS // 10 + 1
    with client.stream("POST", "/streaming_echo", json={"message": message, "repeats": repeats, "delay": 0}) as r:
        assert r.status_code == 422


def test_duration_bounded():
    with client.stream("POST", "/streaming_echo", json={"message": "x", "repeats": 1000, "delay": 1}) as r:
        assert r.status_code == 422
    assert client.post("/streaming_echo", json={"message": "x", "delay": -1}).status_code == 422
