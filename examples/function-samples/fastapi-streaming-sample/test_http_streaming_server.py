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

import importlib.util
import os
from pathlib import Path
import unittest
from unittest import mock

from fastapi.testclient import TestClient

SERVER = Path(__file__).with_name("http_streaming_server.py")


def load_server(**limits):
    """Import a fresh copy of the server with the given limit environment variables."""
    env = {name: str(value) for name, value in limits.items()}
    with mock.patch.dict(os.environ, env):
        spec = importlib.util.spec_from_file_location(f"streaming_server_{id(env)}", SERVER)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    return module


class StreamingLimitTest(unittest.TestCase):
    def client(self, **limits):
        return TestClient(load_server(**limits).app)

    def test_streams_each_word(self):
        response = self.client().post(
            "/streaming_echo", json={"message": "hello there", "repeats": 2, "delay": 0})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.text, "data: hello\n\ndata: there\n\n" * 2)

    def test_default_limits_reject_huge_repeats(self):
        response = self.client().post("/streaming_echo", json={"message": "x", "repeats": 10**9})
        self.assertEqual(response.status_code, 422)

    def test_rejects_message_over_byte_limit(self):
        client = self.client(ECHO_MAX_MESSAGE_BYTES=4)
        self.assertEqual(client.post("/streaming_echo", json={"message": "abcde", "delay": 0}).status_code, 422)

    def test_rejects_response_over_byte_limit(self):
        # "a b" streams two 9-byte events per repeat.
        client = self.client(ECHO_MAX_RESPONSE_BYTES=18)
        request = {"message": "a b", "repeats": 1, "delay": 0}
        self.assertEqual(client.post("/streaming_echo", json=request).status_code, 200)
        request["repeats"] = 2
        self.assertEqual(client.post("/streaming_echo", json=request).status_code, 422)

    def test_rejects_bad_repeats_and_delays(self):
        client = self.client(ECHO_MAX_REPEATS=2, ECHO_MAX_DELAY_SECONDS=1)
        for request in ({"message": "a", "repeats": 3}, {"message": "a", "repeats": -1},
                        {"message": "a", "delay": 2}, {"message": "a", "delay": -0.1}):
            self.assertEqual(client.post("/streaming_echo", json=request).status_code, 422, request)
        response = client.post("/streaming_echo", content='{"message": "a", "delay": NaN}',
                               headers={"Content-Type": "application/json"})
        self.assertEqual(response.status_code, 422)

    def test_stream_time_counts_every_word(self):
        client = self.client(ECHO_MAX_STREAM_SECONDS=1)
        request = {"message": "a b c", "repeats": 1, "delay": 0.5}
        self.assertEqual(client.post("/streaming_echo", json=request).status_code, 422)
        request["message"] = "a b"
        request["delay"] = 0
        self.assertEqual(client.post("/streaming_echo", json=request).status_code, 200)

    def test_invalid_limit_environment_fails_startup(self):
        for value in ("-1", "inf", "lots"):
            with self.assertRaises(ValueError, msg=value):
                load_server(ECHO_MAX_STREAM_SECONDS=value)


if __name__ == "__main__":
    unittest.main()
