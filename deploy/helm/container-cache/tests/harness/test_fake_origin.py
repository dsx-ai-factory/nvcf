#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Self-test for fake_origin.py: the harness assertions are only as good as the
# origin's contract, so pin that contract down without docker or a proxy.
#
#   python3 -m unittest discover -s deploy/helm/container-cache/tests/harness

import http.client
import json
import os
import sys
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlsplit

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import fake_origin  # noqa: E402

RESOLVE = "/org/model/resolve/main/model.safetensors"


class FakeOriginTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server, cls.state = fake_origin.serve(0, bind="127.0.0.1")
        cls.port = cls.server.server_address[1]
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        self.state.reset()

    def request(self, method, path, host, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        conn.request(method, path, headers={"Host": host, **(headers or {})})
        resp = conn.getresponse()
        body = resp.read()
        conn.close()
        return resp, body

    def counts(self):
        _, body = self.request("GET", "/__origin/counts", "control")
        return json.loads(body)

    def test_resolve_signs_every_redirect_differently(self):
        first, _ = self.request("GET", RESOLVE, fake_origin.HF_HOST)
        second, _ = self.request("GET", RESOLVE, fake_origin.HF_HOST)
        self.assertEqual(first.status, 302)
        self.assertEqual(first.getheader("Cache-Control"), "no-store")
        self.assertNotEqual(first.getheader("Location"), second.getheader("Location"))
        self.assertTrue(first.getheader("Location").startswith(f"https://{fake_origin.CDN_HOST}/blobs/"))

    def test_blob_requires_a_signature(self):
        resp, _ = self.request("GET", "/blobs/model.safetensors", fake_origin.CDN_HOST)
        self.assertEqual(resp.status, 403)

    def test_blob_serves_full_body_and_ranges(self):
        redirect, _ = self.request("GET", RESOLVE, fake_origin.HF_HOST)
        cdn = urlsplit(redirect.getheader("Location"))
        path = f"{cdn.path}?{cdn.query}"
        blob = fake_origin.BLOBS["model.safetensors"]

        full, body = self.request("GET", path, fake_origin.CDN_HOST)
        self.assertEqual((full.status, body), (200, blob))

        for rng, want in [("bytes=0-99", blob[:100]), ("bytes=-100", blob[-100:]),
                          ("bytes=16000-", blob[16000:])]:
            part, body = self.request("GET", path, fake_origin.CDN_HOST, {"Range": rng})
            self.assertEqual((part.status, body), (206, want), rng)

        bad, body = self.request("GET", path, fake_origin.CDN_HOST, {"Range": "bytes=0--1"})
        self.assertEqual((bad.status, body), (200, blob), "malformed range is tolerated")

        unsat, _ = self.request("GET", path, fake_origin.CDN_HOST, {"Range": "bytes=99999-"})
        self.assertEqual(unsat.status, 416)

    def test_counts_per_host_and_path_and_ignores_control(self):
        self.request("GET", RESOLVE, fake_origin.HF_HOST)
        self.request("GET", RESOLVE, fake_origin.HF_HOST)
        self.request("GET", "/blobs/config.json?X-Amz-Signature=x", fake_origin.CDN_HOST)
        self.counts()  # control traffic must not count
        got = self.counts()
        self.assertEqual(got["total"], 3)
        self.assertEqual(got["by_path"][f"{fake_origin.HF_HOST} {RESOLVE}"], 2)
        self.assertEqual(got["by_path"][f"{fake_origin.CDN_HOST} /blobs/config.json"], 1)

    def test_forced_status_is_no_store_and_reset_restores(self):
        self.request("POST", "/__origin/config?status=429", "control")
        resp, _ = self.request("GET", RESOLVE, fake_origin.HF_HOST)
        self.assertEqual(resp.status, 429)
        self.assertEqual(resp.getheader("Cache-Control"), "no-store")
        self.request("POST", "/__origin/reset", "control")
        resp, _ = self.request("GET", RESOLVE, fake_origin.HF_HOST)
        self.assertEqual(resp.status, 302)
        self.assertEqual(self.counts()["total"], 1, "reset zeroes the counter")

    def test_delay_lets_concurrent_requests_overlap(self):
        self.request("POST", "/__origin/config?delay_ms=300", "control")
        path = "/blobs/config.json?X-Amz-Signature=x"
        with ThreadPoolExecutor(max_workers=8) as pool:
            statuses = list(pool.map(
                lambda _: self.request("GET", path, fake_origin.CDN_HOST)[0].status, range(8)))
        self.assertEqual(statuses, [200] * 8)
        # Without a cache in front, every request reaches the origin. The
        # harness asserts this drops to 1 with proxy_cache_lock.
        self.assertEqual(self.counts()["total"], 8)


if __name__ == "__main__":
    unittest.main()
