(function () {
  "use strict";
  const isLocal = ["localhost", "127.0.0.1"].includes(window.location.hostname);
  const config = Object.freeze({
    apiBaseUrl: isLocal ? "" : "https://atlas-cluster-control.vercel.app",
    siteBasePath: isLocal ? "/" : "/ai_cluster_project/"
  });
  window.ATLAS_CONFIG = config;
  window.atlasSitePath = function (path) {
    const value = String(path || "/");
    const origin = window.location.origin;
    const basePath = config.siteBasePath === "/" ? "" : "/" + config.siteBasePath.split("/").filter(Boolean).join("/");
    const baseRoot = basePath ? basePath + "/" : "/";
    const resolved = new URL(value, origin + baseRoot);
    if (resolved.origin !== origin) return resolved.href;
    if (!basePath) return resolved.pathname + resolved.search + resolved.hash;
    let pathname = resolved.pathname;
    if (pathname === basePath) pathname = baseRoot;
    else if (!pathname.startsWith(baseRoot)) pathname = baseRoot + pathname.replace(/^\/+/, "");
    return pathname + resolved.search + resolved.hash;
  };
  window.atlasCurrentPath = function () {
    const pathname = window.location.pathname;
    if (config.siteBasePath !== "/" && pathname.startsWith(config.siteBasePath)) {
      const rest = pathname.slice(config.siteBasePath.length);
      return rest ? "/" + rest : "/";
    }
    return pathname || "/";
  };
  const nativeFetch = window.fetch.bind(window);
  window.fetch = async function (input, init) {
    const rawUrl = typeof input === "string" || input instanceof URL ? String(input) : input && input.url ? input.url : String(input);
    const parsed = new URL(rawUrl, window.location.href);
    if (!parsed.pathname.startsWith("/api/")) return nativeFetch(input, init);
    const sourceHeaders = input instanceof Request ? input.headers : undefined;
    const headers = new Headers(sourceHeaders || undefined);
    new Headers(init && init.headers || undefined).forEach((value, key) => headers.set(key, value));
    try {
      const token = window.sessionStorage.getItem("atlas_session_token");
      if (token && !headers.has("Authorization")) headers.set("Authorization", "Bearer " + token);
    } catch (_) {}
    const options = { ...(init || {}), headers, credentials: config.apiBaseUrl ? "omit" : "same-origin" };
    const target = config.apiBaseUrl ? config.apiBaseUrl.replace(/\/+$/, "") + parsed.pathname + parsed.search : parsed.pathname + parsed.search;
    const response = await nativeFetch(target, options);
    if (parsed.pathname === "/api/auth/login" && response.ok) {
      try { const payload = await response.clone().json(); if (payload && payload.sessionToken) window.sessionStorage.setItem("atlas_session_token", payload.sessionToken); } catch (_) {}
    }
    if (parsed.pathname === "/api/auth/logout") {
      try { window.sessionStorage.removeItem("atlas_session_token"); } catch (_) {}
    }
    return response;
  };
})();
