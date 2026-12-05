import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import vm from "node:vm";

const read = (file) => fs.readFileSync(new URL("../" + file, import.meta.url), "utf8");

function browserAt(pathname, hostname = "omar-egyptdev.github.io") {
  const origin = "https://" + hostname;
  const values = new Map();
  const calls = [];
  const window = {
    location: { hostname, pathname, href: origin + pathname, origin },
    sessionStorage: {
      getItem: (key) => values.get(key) || null,
      setItem: (key, value) => values.set(key, value),
      removeItem: (key) => values.delete(key)
    },
    fetch: async (url, options) => {
      calls.push({ url: String(url), options });
      return new Response(JSON.stringify({ ok: true, sessionToken: "test-session" }), {
        status: 200,
        headers: { "Content-Type": "application/json" }
      });
    }
  };
  vm.runInNewContext(read("atlas-config.js"), { window, URL, Headers, Request, Response });
  return { window, calls, values };
}

test("Pages paths preserve the repository prefix without duplicating it", () => {
  const { window } = browserAt("/ai_cluster_project/");
  assert.equal(window.atlasSitePath("/login.html"), "/ai_cluster_project/login.html");
  assert.equal(window.atlasSitePath("login.html"), "/ai_cluster_project/login.html");
  assert.equal(window.atlasSitePath("/ai_cluster_project/login.html"), "/ai_cluster_project/login.html");
  assert.equal(window.atlasSitePath("/bank.html#deposit"), "/ai_cluster_project/bank.html#deposit");
  assert.equal(window.atlasSitePath("/"), "/ai_cluster_project/");
  assert.equal(window.atlasCurrentPath(), "/");
  const nested = browserAt("/ai_cluster_project/cluster/ATL-A01").window;
  assert.equal(nested.atlasCurrentPath(), "/cluster/ATL-A01");
  const local = browserAt("/login.html", "localhost").window;
  assert.equal(local.atlasSitePath("/login.html"), "/login.html");
});

test("API requests go to Vercel and login stores a bearer session token", async () => {
  const { window, calls, values } = browserAt("/ai_cluster_project/login.html");
  await window.fetch("/api/auth/login", { method: "POST", headers: { "Content-Type": "application/json" }, body: "{}" });
  assert.equal(calls[0].url, "https://atlas-cluster-control.vercel.app/api/auth/login");
  assert.equal(values.get("atlas_session_token"), "test-session");
  await window.fetch("/api/auth/me");
  assert.equal(calls[1].url, "https://atlas-cluster-control.vercel.app/api/auth/me");
  assert.equal(calls[1].options.headers.get("Authorization"), "Bearer test-session");
});

test("Vercel API handler exposes the existing server without starting local billing timers", () => {
  const server = read("server.js");
  const api = read("api/[...path].js");
  assert.match(api, /handleRequest/);
  for (const route of ["api/auth/login.js", "api/auth/logout.js", "api/auth/me.js", "api/bank/deposit.js", "api/bank/transfer.js"]) {
    assert.match(read(route), /handleRequest/);
  }
  assert.match(server, /export async function handleRequest/);
  assert.match(server, /Access-Control-Allow-Origin/);
  assert.match(server, /sessionToken: token/);
  assert.match(server, /authorization\.match\(\/\^Bearer\\s\+/);
  assert.match(server, /if \(!process\.env\.VERCEL\)/);
  assert.match(server, /api\/status/);
  const vercel = JSON.parse(read("vercel.json"));
  assert.deepEqual(vercel.redirects, [{ source: "/", destination: "/api/status", permanent: false }]);
});
