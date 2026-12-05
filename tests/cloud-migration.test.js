import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import vm from "node:vm";

const root = process.cwd();
const read = (file) => fs.readFileSync(path.join(root, file), "utf8");


function loadAtlasBrowserConfig(pathname, hostname = "omar-egyptdev.github.io") {
  const origin = "https://" + hostname;
  const window = {
    location: { hostname, pathname, href: origin + pathname, origin },
    fetch: async () => new Response("{}", { status: 200 })
  };
  vm.runInNewContext(read("atlas-config.js"), {
    window,
    URL,
    Headers,
    Request,
    Response,
    console,
    setTimeout,
    clearTimeout
  });
  return window;
}

test("GitHub Pages login redirects preserve the repository base path", () => {
  const browser = loadAtlasBrowserConfig("/ai_cluster_project/");
  assert.equal(browser.atlasSitePath("/login.html"), "/ai_cluster_project/login.html");
  assert.equal(browser.atlasSitePath("login.html"), "/ai_cluster_project/login.html");
  assert.equal(browser.atlasSitePath("/ai_cluster_project/login.html"), "/ai_cluster_project/login.html");
  assert.equal(browser.atlasSitePath("/bank.html#deposit"), "/ai_cluster_project/bank.html#deposit");
  assert.equal(browser.atlasSitePath("/"), "/ai_cluster_project/");
  assert.equal(browser.atlasCurrentPath(), "/");

  const nested = loadAtlasBrowserConfig("/ai_cluster_project/cluster/ATL-A01");
  assert.equal(nested.atlasCurrentPath(), "/cluster/ATL-A01");
  assert.equal(nested.atlasSitePath("/login.html"), "/ai_cluster_project/login.html");

  const local = loadAtlasBrowserConfig("/clusters", "localhost");
  assert.equal(local.atlasSitePath("/login.html"), "/login.html");
});

test("Vercel deploys the API function instead of launching the local server process", () => {
  const api = read("api/[...path].js");
  const server = read("server.js");
  const pkg = JSON.parse(read("package.json"));
  const vercel = JSON.parse(read("vercel.json"));
  assert.match(api, /handleRequest/);
  assert.match(server, /export async function handleRequest/);
  assert.match(server, /http.createServer\(handleRequest\)/);
  assert.equal(pkg.main, undefined);
  assert.deepEqual(vercel.rewrites, [{ source: "/", destination: "/api/status" }]);
  const ignored = read(".vercelignore").trim().split(/\r?\n/);
  for (const file of ["index.html", "bank.html", "login.html", "atlas-config.js"]) {
    assert.ok(ignored.includes(file), "Vercel must exclude " + file);
  }
});

test("existing VM data is preserved by additive schema changes", () => {
  const server = read("server.js");
  assert.doesNotMatch(server, /DROP TABLE IF EXISTS vms/i);
  assert.match(server, /ADD COLUMN IF NOT EXISTS cpu_model/);
});

test("billing SQL is serialized, idempotent and catches up full elapsed intervals", () => {
  const sql = read("database/migrations/20261205_001_cloud_runtime.sql");
  assert.match(sql, /CREATE TABLE IF NOT EXISTS atlas_runtime_state/i);
  assert.match(sql, /CREATE OR REPLACE FUNCTION atlas_process_billing_tick/i);
  assert.match(sql, /FOR UPDATE/i);
  assert.match(sql, /last_billed_at/i);
  assert.match(sql, /ROW_NUMBER\(\) OVER/i);
  assert.match(sql, /MOD\(exact_cents_numerator/i);
  assert.doesNotMatch(sql, /LEAST\(\s*60\s*,/i);
  assert.match(sql, /v_requested_elapsed_seconds/);
  assert.match(sql, /FLOOR\(v_total_balance \/ v_unit_charge\)/i);
  assert.match(sql, /'requestedElapsedSeconds'/);
});

test("deposit, transfer and cluster configuration changes settle old usage first", () => {
  const server = read("server.js");
  assert.match(server, /Settle all accrued operating costs before newly deposited funds/);
  assert.match(server, /Settle first, so the sender's funds check includes the latest electricity cost/);
  assert.match(server, /Charge the preceding period using the old cluster power\/load configuration/);
});

test("Cloudflare keeps realtime WebSockets and calls Vercel on a 15-minute schedule without database credentials", () => {
  const worker = read("cloudflare/worker.js");
  const config = JSON.parse(read("cloudflare/wrangler.jsonc"));
  assert.match(worker, /acceptWebSocket/);
  assert.match(worker, /ATLAS_INTERNAL_PUBLISH_SECRET/);
  assert.match(worker, /ATLAS_REALTIME_SECRET/);
  assert.match(worker, /ATLAS_BILLING_CRON_SECRET/);
  assert.match(worker, /ATLAS_BACKEND_URL/);
  assert.match(worker, /api\/internal\/billing\/tick/);
  assert.doesNotMatch(worker, /@neondatabase\/serverless|DATABASE_URL|async alarm\(/);
  assert.equal(config.name, "atlas-cloud-worker");
  assert.deepEqual(config.triggers.crons, ["*/15 * * * *"]);
  assert.ok(config.durable_objects.bindings.some((binding) => binding.class_name === "AtlasRealtimeHub"));
  assert.ok(config.migrations.some((migration) => migration.new_sqlite_classes.includes("AtlasRealtimeHub")));
});

test("bank realtime publishing targets the accounts affected by a batch", () => {
  const worker = read("cloudflare/worker.js");
  assert.match(worker, /Array\.isArray\(data\?\.balances\)/);
  assert.match(worker, /this\.ctx\.getTags\(socket\)/);
});

test("Pages builds the root dashboard and bypasses Jekyll processing", () => {
  const workflow = read(".github/workflows/deploy-pages.yml");
  assert.match(workflow, /branches: \[main\]/);
  assert.match(workflow, /cp index\.html bank\.html login\.html atlas-config\.js _site\//);
  assert.match(workflow, /touch _site\/.nojekyll/);
  assert.match(workflow, /cp index\.html _site\/404\.html/);
});

test("public pages use the cloud configuration while local development retains SSE", () => {
  for (const file of ["index.html", "bank.html", "login.html"]) {
    const html = read(file);
    assert.match(html, /atlas-config\.js/);
    assert.doesNotMatch(html, /new EventSource\(/);
  }
  const config = read("atlas-config.js");
  assert.match(config, /atlas_session_token/);
  assert.match(config, /connectAtlasEvents/);
  assert.match(config, /if \(isLocal\) return new EventSource/);
});

test("Vercel root status is independent of Neon and scheduler access is authenticated", () => {
  const server = read("server.js");
  assert.match(server, /This is the backend server of Atlas Cluster Control/);
  assert.match(server, /ATLAS_BILLING_CRON_SECRET/);
  assert.match(server, /timingSafeEqual/);
  assert.match(server, /api\/internal\/billing\/tick/);
});

test("CI smoke tests exercise Vercel root status and Cloudflare health endpoints", () => {
  const workflow = read(".github/workflows/validate-cloud-migration.yml");
  assert.match(workflow, /Smoke test Vercel preview status endpoint/);
  assert.match(workflow, /BASE="https:\/\/atlas-cluster-control-git-cloud-migratio-6ee036-omar782projects\.vercel\.app"/);
  assert.ok(workflow.includes('"$BASE/api/status"'));
  assert.match(workflow, /Smoke test deployed Cloudflare Worker/);
  assert.match(workflow, /atlas-cloud-worker\.omar-refat7815\.workers\.dev\/health/);
});

test("bank GET returns the current billing rate for client interpolation", () => {
  const server = read("server.js");
  const sql = read("database/migrations/20261205_001_cloud_runtime.sql");
  assert.match(server, /billing: billing \? \{/);
  assert.match(server, /chargePerSecond: String\(billing\.chargePerSecond/);
  assert.match(sql, /'processed', FALSE,[\s\S]*?'chargePerSecond', v_unit_charge::TEXT/);
});

test("dashboard and bank interpolate balances locally without polling Neon", () => {
  for (const file of ["index.html", "bank.html"]) {
    const html = read(file);
    assert.match(html, /function projectedMoney\(value\)/);
    assert.match(html, /function projectedSystemTotal\(values\)/);
    assert.match(html, /setBillingProjection\(data\)/);
    assert.match(html, /setInterval\(/);
  }
  assert.match(read("bank.html"), /let fleetPowered = true/);
  const worker = read("cloudflare/worker.js");
  assert.doesNotMatch(worker, /@neondatabase\/serverless|DATABASE_URL/);
});

test("Cloudflare explicitly exposes the worker on workers.dev", () => {
  const config = JSON.parse(read("cloudflare/wrangler.jsonc"));
  assert.equal(config.workers_dev, true);
});
