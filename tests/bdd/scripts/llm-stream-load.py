#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Stream chat completions while an operator action removes a serving instance.

Workers send the visible request body in a loop. After the warm-up, the script
runs the action command once, then polls the until command until its trimmed
output equals the expected text, keeps the load for the tail period, and stops.
Every response must be HTTP 200 with a complete server-sent event stream: at
least one chunk, no error event, string content, and a final "data: [DONE]".
Every request started before the stop must finish within the request timeout.
The function API key is read from the nvcf-cli state file and never printed.
"""

import argparse
import http.client
import json
from pathlib import Path
import shlex
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request


def stream_problem(status, body, expect_content):
    """Return why a streamed response is incomplete, or None when it is complete."""
    if status != 200:
        return f"HTTP {status}"
    events = [line[len("data:"):].strip() for line in body.splitlines() if line.startswith("data:")]
    if not events:
        return "no stream events"
    if events[-1] != "[DONE]":
        return "stream ended without data: [DONE]"
    content = []
    for event in events[:-1]:
        try:
            chunk = json.loads(event)
        except json.JSONDecodeError:
            return "stream event is not JSON"
        if not isinstance(chunk, dict) or "error" in chunk:
            return "stream carried an error event"
        choices = chunk.get("choices")
        if choices is None:
            choices = []
        if not isinstance(choices, list):
            return "stream chunk has malformed choices"
        for choice in choices:
            delta = choice.get("delta") if isinstance(choice, dict) else None
            if delta is None:
                delta = {}
            if not isinstance(choice, dict) or not isinstance(delta, dict):
                return "stream chunk has a malformed choice"
            text = delta.get("content")
            if text is None:
                continue
            if not isinstance(text, str):
                return "stream chunk has non-string content"
            content.append(text)
    if len(events) < 2:
        return "stream had no chunks"
    if expect_content and expect_content not in "".join(content):
        return "stream content is incomplete"
    return None


class Load:
    def __init__(self, args, api_key):
        self.args = args
        self.api_key = api_key
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.results = []
        self.unfinished = 0

    def send(self):
        request = urllib.request.Request(
            self.args.url,
            data=self.args.body.encode(),
            method="POST",
            headers={"Authorization": "Bearer " + self.api_key, "Content-Type": "application/json"},
        )
        started = time.monotonic()
        try:
            with urllib.request.urlopen(request, timeout=self.args.request_timeout) as response:
                status = response.status
                problem = stream_problem(status, response.read().decode(errors="replace"), self.args.expect_content)
        except urllib.error.HTTPError as err:
            status, problem = err.code, f"HTTP {err.code}"
        except (OSError, http.client.HTTPException) as err:
            status, problem = 0, f"transport error: {type(err).__name__}"
        with self.lock:
            self.results.append({"start": started, "end": time.monotonic(), "status": status, "problem": problem})

    def worker(self):
        while not self.stop.is_set():
            self.send()

    def run_command(self, text):
        """Run a command; a timeout or launch failure counts as exit 1 so polls retry it."""
        try:
            return subprocess.run(shlex.split(text), capture_output=True, text=True, timeout=self.args.command_timeout)
        except (subprocess.TimeoutExpired, OSError) as err:
            return subprocess.CompletedProcess(text, 1, "", type(err).__name__)

    def run(self):
        workers = [threading.Thread(target=self.worker, daemon=True) for _ in range(self.args.concurrency)]
        for thread in workers:
            thread.start()
        try:
            return self.drive()
        finally:
            self.stop.set()
            deadline = time.monotonic() + self.args.request_timeout + 5
            for thread in workers:
                thread.join(max(0, deadline - time.monotonic()))
            # A request that keeps receiving bytes never hits the socket
            # timeout, so it has no result yet; count it so the run fails.
            self.unfinished = sum(1 for thread in workers if thread.is_alive())

    def drive(self):
        time.sleep(self.args.warmup)
        action_at = time.monotonic()
        action = self.run_command(self.args.action)
        if action.returncode != 0:
            print(f"action exited {action.returncode}: {action.stderr.strip()}", file=sys.stderr)
            return None
        deadline = action_at + self.args.until_timeout
        observed = ""
        while True:
            until = self.run_command(self.args.until)
            observed = until.stdout.strip()
            if until.returncode == 0 and observed == self.args.until_output:
                break
            if time.monotonic() >= deadline:
                print(f"until command did not print {self.args.until_output!r} before timeout; last output {observed!r}",
                      file=sys.stderr)
                return None
            time.sleep(self.args.poll_interval)
        removed_at = time.monotonic()
        print(f"instance removal observed {removed_at - action_at:.1f}s after the action", flush=True)
        time.sleep(self.args.tail)
        return action_at, removed_at


def parse_args(argv):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", required=True, help="chat completions URL")
    parser.add_argument("--body", required=True, help="JSON request body; it should request a stream")
    parser.add_argument("--state-file", required=True, help="nvcf-cli state file holding the function API key")
    parser.add_argument("--expect-content", default="", help="text the assembled stream content must contain")
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--warmup", type=float, default=15, help="seconds of load before the action")
    parser.add_argument("--action", required=True, help="command that removes one serving instance")
    parser.add_argument("--until", required=True, help="command polled after the action")
    parser.add_argument("--until-output", required=True, help="trimmed until output that ends the removal")
    parser.add_argument("--until-timeout", type=float, default=300, help="seconds from the action")
    parser.add_argument("--poll-interval", type=float, default=2)
    parser.add_argument("--tail", type=float, default=10, help="seconds of load after the removal")
    parser.add_argument("--request-timeout", type=float, default=120)
    parser.add_argument("--command-timeout", type=float, default=60)
    args = parser.parse_args(argv)
    if args.concurrency < 1:
        parser.error("--concurrency must be at least 1")
    return args


def main(argv):
    args = parse_args(argv)
    try:
        api_key = json.loads(Path(args.state_file).read_text())["apiKey"]
    except (OSError, ValueError, KeyError, TypeError):
        print("nvcf-cli state file has no function API key; run nvcf-cli api-key generate first", file=sys.stderr)
        return 2
    load = Load(args, api_key)
    window = load.run()
    if window is None:
        print("llm stream load failed: the removal did not complete", file=sys.stderr)
        return 1
    action_at, removed_at = window
    failures = [r for r in load.results if r["problem"]]
    overlapping = sum(1 for r in load.results if r["start"] < removed_at and r["end"] > action_at)
    for failure in failures:
        print(f"response at {failure['start'] - action_at:+.1f}s from the action: {failure['problem']}", file=sys.stderr)
    summary = (f"{len(load.results)} responses, {len(failures)} incomplete, {load.unfinished} unfinished, "
               f"{overlapping} overlapped the removal")
    if failures or load.unfinished or not overlapping:
        print(f"llm stream load failed: {summary}", file=sys.stderr)
        return 1
    print(f"llm stream load passed: {summary}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
