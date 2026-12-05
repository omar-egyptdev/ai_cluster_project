import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";

const root = process.cwd();
const read = (file) => fs.readFileSync(path.join(root, file), "utf8");

test("Vercel catch-all delegates to the shared Node request handler", () => {
  const api = read("api/[...path].js");
  const server = read("server.js");
  assert.match(api, /import \{ handleRequest \} from ["']\.\.\/server\.js["']/);
  assert.match(server, /export async function handleRequest\(req, res\)/);
  assert.match(server, /if \(!process\.env\.VERCEL/);
  assert.match(server, /http\.createServer\(handleRequest\)/);
});

test("cloud migration never drops the existing VM table", () => {
  const server = read("server.js");
  assert.doesNotMatch(server, /DROP TABLE IF EXISTS vms/i);
  assert.match(server, /ADD COLUMN IF NOT EXISTS cpu_model/);
});

test("versioned SQL migration installs an idempotent, atomic billing routine", () => {
  const sql = read("database/migrations/20261205_001_cloud_runtime.sql");
  assert.match(sql, /CREATE TABLE IF NOT EXISTS atlas_runtime_state/i);
  assert.match(sql, /CREATE OR REPLACE FUNCTION atlas_process_billing_tick/i);
  assert.match(sql, /FOR UPDATE/i);
  assert.match(sql, /last_billed_at/i);
  assert.match(sql, /ROW_NUMBER\(\) OVER/i);
  assert.match(sql, /NUMERIC/i);
  assert.match(sql, /MW\|GW\|KW/i);
});

test("Cloudflare worker has an alarm, WebSocket hub and shared database binding", () => {
  const worker = read("cloudflare/worker.js");
  const config = JSON.parse(read("cloudflare/wrangler.jsonc"));
  assert.match(worker, /async alarm\(\)/);
  assert.match(worker, /atlas_process_billing_tick/);
  assert.match(worker, /acceptWebSocket/);
  assert.match(worker, /ATLAS_INTERNAL_PUBLISH_SECRET/);
  assert.equal(config.name, "atlas-cloud-worker");
  assert.ok(config.durable_objects.bindings.some((binding) => binding.class_name === "AtlasRealtimeHub"));
  assert.ok(config.migrations.some((migration) => migration.new_sqlite_classes.includes("AtlasRealtimeHub")));
});

test("static pages use the cloud configuration and no longer depend on EventSource", () => {
  for (const file of ["index.html", "bank.html", "login.html"]) {
    const html = read(file);
    assert.match(html, /atlas-config\.js/);
    assert.doesNotMatch(html, /new EventSource\(/);
  }
  const config = read("atlas-config.js");
  assert.match(config, /atlas_session_token/);
  assert.match(config, /connectAtlasEvents/);
});

test("billing allocation stays in cents for very large NUMERIC balances", () => {
  const sql = read("database/migrations/20261205_001_cloud_runtime.sql");
  assert.match(sql, /\(p\.balance \* 100\) \* \(v_charge_total \* 100\)/);
  assert.match(sql, /MOD\(exact_cents_numerator, NULLIF\(total_balance_cents, 0\)\)/);
  assert.match(sql, /WHEN position <= \(v_charge_total \* 100 - allocated_cents\)/);
});

test("Cloudflare uses Neon's serverless HTTP driver, not a missing Hyperdrive binding", () => {
  const worker = read("cloudflare/worker.js");
  const pkg = JSON.parse(read("cloudflare/package.json"));
  assert.match(worker, /import \{ neon \} from ["']@neondatabase\/serverless["']/);
  assert.match(worker, /neon\(this\.env\.DATABASE_URL\)/);
  assert.ok(pkg.dependencies["@neondatabase/serverless"]);
  assert.doesNotMatch(worker, /ATLAS_DB/);
});

test("local development keeps its original SSE transport", () => {
  const config = read("atlas-config.js");
  assert.match(config, /if \(isLocal\) return new EventSource\(["']\/api\/stream["']\)/);
});

test("Vercel serves an API status response instead of requiring frontend files", () => {
  const server = read("server.js");
  assert.match(server, /process\.env\.VERCEL && !String\(req\.url \|\| ""\)\.startsWith\(["']\/api\/["']\)/);
  assert.match(server, /frontend: "GitHub Pages"/);
});
