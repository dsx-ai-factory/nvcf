// SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import * as React from "react";

type Catalog = { versions: string[]; catalog_version: string; digest: string };
type Matrix = { "control-plane": string; "compute-plane": string; observability: string };
type Check = { text: string; status: string };
type Plan = {
  request: { from: string; to: string };
  status: string;
  message: string;
  catalog_version: string;
  digest: string;
  path: { version: string; stacks: Matrix }[];
  required_stops: { id: string; version: string; reason: string; checks: Check[] }[];
  legs: {
    id: string; from: string; to: string; procedure: string; reason: string;
    support: string; qualification: string; evidence: string;
    prerequisites: string[]; configuration: string[]; checks: Check[];
    updates: { stack: string; version: string; matrix: Matrix; check: Check }[];
  }[];
};

type Engine = {
  Go: new () => { importObject: WebAssembly.Imports; run(instance: WebAssembly.Instance): Promise<void> };
  upgradeError?: string;
  upgradeCatalog(): string;
  upgradePlan(request: string): string;
  upgradeMarkdown(request: string): string;
};

const engine = globalThis as unknown as Engine;
let loading: Promise<Catalog> | undefined;

// The staging tool bundles both inputs into this page. Run Go only in the
// browser, after hydration, even when Fern renders the component on the server.
async function start(): Promise<Catalog> {
  /* GO_RUNTIME */
  const compressed = Uint8Array.from(atob("WASM_GZIP"), c => c.charCodeAt(0));
  const stream = new Blob([compressed]).stream().pipeThrough(new DecompressionStream("gzip"));
  const go = new engine.Go();
  const { instance } = await WebAssembly.instantiate(await new Response(stream).arrayBuffer(), go.importObject);
  void go.run(instance);
  if (engine.upgradeError) throw Error(engine.upgradeError);
  return JSON.parse(engine.upgradeCatalog());
}

const pages: Record<string, string> = {/* GUIDE_SLUGS */};
function guide(source: string) {
  if (source.startsWith("https://")) return source;
  const [file, anchor] = source.split("#");
  const sibling = location.pathname.endsWith("/") ? "../" : "./";
  return sibling + pages[file] + (anchor ? "#" + anchor : "");
}

function MatrixView({ stacks }: { stacks: Matrix }) {
  return <span className="versions">Control Plane {stacks["control-plane"]} / Compute Plane {stacks["compute-plane"]} / Observability {stacks.observability}</span>;
}

function ReleasePath({ plan }: { plan: Plan }) {
  if (plan.path.length < 2) return null;
  return <ol className="release-path" role="list" aria-label="Upgrade path">
    {plan.path.map(({ version }, index) => {
      const required = plan.required_stops.some(stop => stop.version === version);
      const label = index === 0 ? "Current" : index === plan.path.length - 1 ? "Target" :
        required ? "Required upgrade stop" : "Intermediate release";
      return <li key={version}>
        {index > 0 && <svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor"
          strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
          <path d="M3 12h18m-7-7 7 7-7 7" />
        </svg>}
        <span className={required ? "release required" : "release"}>{version}</span>
        <span>{label}</span>
      </li>;
    })}
  </ol>;
}

function Checks({ checks }: { checks: Check[] }) {
  return <ul>{checks.map((c, i) => <li key={i}>{c.text} ({c.status})</li>)}</ul>;
}

function download(plan: Plan, format: "json" | "md") {
  const json = format === "json";
  const text = json ? JSON.stringify(plan, null, 2) : engine.upgradeMarkdown(JSON.stringify(plan.request));
  const a = document.createElement("a");
  a.href = URL.createObjectURL(new Blob([text], { type: json ? "application/json" : "text/markdown" }));
  a.download = "upgrade-plan." + format;
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
}

function Result({ plan }: { plan: Plan }) {
  const [notice, setNotice] = React.useState("");
  const { from, to } = plan.request;
  async function share() {
    const url = new URL(location.href);
    url.search = "";
    url.hash = new URLSearchParams({ From: from, To: to }).toString();
    try {
      await navigator.clipboard.writeText(url.href);
      setNotice("Link copied.");
    } catch {
      setNotice("Copy this link: " + url.href);
    }
  }
  return <section aria-label="Upgrade plan">
    <p role="status"><strong className="outcome">{plan.status}</strong> {plan.message}</p>
    <ReleasePath plan={plan} />
    <pre><code>nvcf-cli self-hosted upgrade plan --from {from} --to {to}</code></pre>
    <p>Catalog {plan.catalog_version} <code className="digest">{plan.digest}</code></p>
    <div className="actions">
      <button type="button" onClick={() => download(plan, "json")}>Download JSON</button>
      <button type="button" onClick={() => download(plan, "md")}>Download Markdown</button>
      <button type="button" onClick={share}>Copy link</button>
    </div>
    <p role="status">{notice}</p>
    {plan.path.length > 0 && <>
      <h3>Stack versions by release</h3>
      <dl className="stack-versions">
        {plan.path.map(r => <React.Fragment key={r.version}>
          <dt>{r.version}</dt>
          <dd><MatrixView stacks={r.stacks} /></dd>
        </React.Fragment>)}
      </dl>
    </>}
    {plan.required_stops.map(stop => <section key={stop.id}>
      <h3>Required upgrade stop at {stop.version}</h3>
      <p>{stop.reason}</p><Checks checks={stop.checks} />
    </section>)}
    {plan.legs.map((leg, index) => <section key={leg.id}>
      <h3 className="transition">
        <span className="transition-number">Transition {index + 1}</span>
        <a href={guide(leg.procedure)}>Upgrade {leg.from} to {leg.to}</a>
      </h3>
      <p>{leg.reason}</p>
      <p>Support: {leg.support}. Qualification: {leg.qualification}. <a href={guide(leg.evidence)}>Evidence</a></p>
      {leg.qualification !== "qualified" && <p>This transition is not marked as qualified.</p>}
      <h4>Prerequisites</h4>
      <ul>{leg.prerequisites.map((p,i) => <li key={i}>{p}</li>)}</ul>
      <h4>Configuration</h4>
      <ul>{leg.configuration.map((p,i) => <li key={i}>{p}</li>)}</ul>
      <h4>Stack update order</h4>
      <ol>{leg.updates.map((u,i) => <li key={i}>
        Update {u.stack} to {u.version}. {u.check.text} ({u.check.status})
        <br /><MatrixView stacks={u.matrix} />
      </li>)}</ol>
      <h4>Completion checks</h4><Checks checks={leg.checks} />
    </section>)}
  </section>;
}

export function UpgradePlanner() {
  const [catalog, setCatalog] = React.useState<Catalog>();
  const [from, setFrom] = React.useState("");
  const [to, setTo] = React.useState("");
  const [plan, setPlan] = React.useState<Plan>();
  const [error, setError] = React.useState("");
  const [warning, setWarning] = React.useState("");
  function select(source: string, target: string) {
    setFrom(source);
    setTo(target);
    setPlan(undefined);
    setWarning("");
  }
  function compute(source: string, target: string) {
    const result = engine.upgradePlan(JSON.stringify({ from: source, to: target }));
    setPlan(JSON.parse(result));
    setWarning("");
  }
  React.useEffect(() => {
    let active = true;
    let remove: (() => void) | undefined;
    loading ??= start();
    loading.then(data => {
      if (!active) return;
      setCatalog(data);
      const versions = data.versions;
      function restore() {
        const values = new URLSearchParams(location.hash.slice(1));
        const source = values.get("From"), target = values.get("To");
        if (source && target && versions.includes(source) && versions.includes(target)) {
          select(source, target);
          compute(source, target);
        } else {
          select(versions[0], versions[versions.length - 1]);
          if (values.has("From") || values.has("To")) {
            setWarning("Invalid link. Choose releases from this catalog.");
          }
        }
      }
      restore();
      window.addEventListener("hashchange", restore);
      remove = () => window.removeEventListener("hashchange", restore);
    }).catch(() => {
      if (active) setError("Cannot load the upgrade planner. Reload the page or use nvcf-cli.");
    });
    return () => { active = false; remove?.(); };
  }, []);
  if (error) return <p role="alert">{error}</p>;
  if (!catalog) return <p role="status">Loading the upgrade catalog...</p>;
  const options = catalog.versions.map(v => <option key={v}>{v}</option>);
  return <div className="nvcf-upgrade-planner">
    <style>{"PLANNER_CSS"}</style>
    <form onSubmit={e => { e.preventDefault(); compute(from, to); }}>
      <label>Current release<br /><select value={from} onChange={e => select(e.target.value, to)}>{options}</select></label>
      <label>Target release<br /><select value={to} onChange={e => select(from, e.target.value)}>{options}</select></label>
      <button type="submit">Plan upgrade</button>
    </form>
    {warning && <p role="alert">{warning}</p>}
    {plan && <Result key={from + "/" + to} plan={plan} />}
  </div>;
}
