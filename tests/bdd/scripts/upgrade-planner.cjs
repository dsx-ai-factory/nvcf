// SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

const { join } = require("node:path");
const { parseArgs } = require("node:util");
const { chromium } = require("playwright");

// Report browser observations. The feature specifies the expected plan.
async function inspect(page) {
  const { values } = parseArgs({
    options: {
      from: { type: "string" },
      to: { type: "string" },
      "collapse-first": { type: "boolean" },
      download: { type: "boolean" },
    },
  });
  await page.goto(process.env.NVCF_UPGRADE_PLANNER_URL, { waitUntil: "domcontentloaded" });
  const planner = page.locator(".nvcf-upgrade-planner");
  await planner.getByLabel("Current release").selectOption(values.from);
  await planner.getByLabel("Target release").selectOption(values.to);
  await planner.getByRole("button", { name: "Plan upgrade" }).click();
  const plan = planner.getByRole("region", { name: "Upgrade plan" });
  await plan.waitFor();
  const path = await plan.locator(".release-path .release:visible").allInnerTexts();
  if (path.length) console.log("Path:", path.join(" -> "));
  const sections = await plan.locator(".transition-number:visible, .required-stop h3:visible").allInnerTexts();
  if (sections.length) console.log("Sections:", sections.join(" / "));
  if (values["collapse-first"]) {
    const details = plan.locator(".transition-card details");
    const states = () => details.evaluateAll(items => items.map(item => item.open).join(", "));
    console.log("Initially open:", await states());
    await details.first().locator("summary").press("Enter");
    console.log("After Enter:", await states());
  }
  console.log(await plan.innerText());
  if (values.download) {
    for (const [format, extension] of [["Markdown", "md"], ["JSON", "json"]]) {
      const [file] = await Promise.all([
        page.waitForEvent("download"),
        plan.getByRole("button", { name: "Download " + format }).click(),
      ]);
      await file.saveAs(join(process.env.BDD_PLAN_DIR, "upgrade-plan." + extension));
    }
  }
}

async function main() {
  const browser = await chromium.launch({ channel: "chrome" });
  try {
    await inspect(await browser.newPage());
  } finally {
    await browser.close();
  }
}

main().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
