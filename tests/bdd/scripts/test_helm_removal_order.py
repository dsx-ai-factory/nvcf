# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import unittest

from check_helm_removal_order import RemovalOrder


def pod(name, grace=None):
    metadata = {"name": name}
    if grace is not None:
        metadata.update(deletionTimestamp="2026-12-12T00:00:00Z", deletionGracePeriodSeconds=grace)
    return {"metadata": metadata}


def observe(*polls):
    order = RemovalOrder()
    for elapsed, pods in enumerate(polls):
        error = order.observe(elapsed, pods)
        if error:
            return order, error
    return order, None


class RemovalOrderTests(unittest.TestCase):
    def test_chart_stops_after_the_utils_pod(self):
        # The kubelet's zero-grace delete and a removed pod both mean the utils pod stopped.
        for utils_stopped in ([pod("utils", grace=0)], []):
            order, error = observe(
                [pod("utils"), pod("chart"), pod("nvcf-smb-server")],
                [pod("utils", grace=120), pod("chart"), pod("nvcf-smb-server")],
                utils_stopped + [pod("chart", grace=30), pod("nvcf-smb-server")],
                [pod("nvcf-smb-server", grace=30)],
            )
            self.assertIsNone(error)
            self.assertTrue(order.removed)
            self.assertEqual((order.utils_stopped_at, order.chart_stopped_at), (2, 2))

    def test_chart_stopping_while_the_utils_pod_runs_fails(self):
        for utils in (pod("utils"), pod("utils", grace=120)):
            for chart in ([pod("chart", grace=30)], []):
                _, error = observe([pod("utils"), pod("chart")], [utils] + chart)
                self.assertEqual(error, "chart pods chart were asked to stop while the utils pod was running")


if __name__ == "__main__":
    unittest.main()
