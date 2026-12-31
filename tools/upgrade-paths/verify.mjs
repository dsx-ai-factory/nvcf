// SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { readFileSync, readdirSync } from "node:fs";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";

const [binary, web, home] = process.argv.slice(2).map(arg => resolve(arg));
const plans = JSON.parse(readFileSync(new URL(
  "../../docs/overview/release-notes/upgrade-plans.json", import.meta.url
), "utf8"));

await import(pathToFileURL(join(web, "wasm_exec.js")));
const go = new globalThis.Go();
const { instance } = await WebAssembly.instantiate(
  readFileSync(join(web, "planner.wasm")), go.importObject
);
void go.run(instance);
assert.equal(globalThis.upgradeError, undefined);
const catalog = JSON.parse(globalThis.upgradeCatalog());
const pairs = new Set(catalog.versions.flatMap(from =>
  catalog.versions.map(to => JSON.stringify({ from, to }))
));
assert.ok(pairs.size > 0);

function cli({ from, to }, format) {
  const result = spawnSync(binary, [
    "--config", join(home, "absent.yaml"), "self-hosted", "upgrade", "plan",
    "--from", from, "--to", to, "--output", format
  ], {
    cwd: home, encoding: "utf8", timeout: 10000,
    // No HOME or credentials. Neither a missing config nor the state
    // manager's fallback path should add diagnostics to a plan.
    env: { PATH: home, KUBECONFIG: join(home, "absent.conf") }
  });
  assert.ifError(result.error);
  assert.equal(result.stderr, "", result.stderr);
  return result;
}

const codes = { planned: 0, "no-change": 0, "invalid-input": 6, "no-path": 7 };
function compare(expected) {
  const request = JSON.stringify(expected.request);
  const json = cli(expected.request, "json");
  assert.equal(json.status, codes[expected.status], request);
  assert.deepEqual(JSON.parse(json.stdout), expected);
  assert.deepEqual(JSON.parse(globalThis.upgradePlan(request)), expected);
  const markdown = cli(expected.request, "markdown");
  assert.equal(markdown.status, json.status);
  assert.equal(markdown.stdout, globalThis.upgradeMarkdown(request));
  assert.ok(markdown.stdout.includes(expected.digest));
  assert.equal(expected.catalog_version, catalog.catalog_version);
  assert.equal(expected.digest, catalog.digest);
}

for (const expected of plans) {
  assert.ok(pairs.delete(JSON.stringify(expected.request)), "duplicate or unknown reference pair");
  compare(expected);
}
assert.equal(pairs.size, 0, "missing reference pairs");
const unknown = JSON.parse(globalThis.upgradePlan(JSON.stringify({
  from: "unknown", to: catalog.versions[0]
})));
assert.equal(unknown.status, "invalid-input");
assert.ok(unknown.message.includes(catalog.catalog_version));
assert.match(unknown.message, /newer nvcf-cli or the Web planner/);
compare(unknown);
for (const invalid of ["{", "{}", "null", '{"from":"a","to":"b","extra":true}']) {
  assert.equal(globalThis.upgradePlan(invalid), null);
  assert.equal(globalThis.upgradeMarkdown(invalid), null);
}
assert.deepEqual(readdirSync(home), [], "planning wrote local files");
console.log(`PASS: ${plans.length} reference pairs and an unknown release match CLI and WASM.`);
