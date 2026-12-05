(function () {
  "use strict";

  const isLocal = ["localhost", "127.0.0.1"].includes(window.location.hostname);
  const config = Object.freeze({
    apiBaseUrl: isLocal ? "" : "https://atlas-cluster-control.vercel.app",
    realtimeUrl: isLocal ? "" : "https://atlas-cloud-worker.omar-refat7815.workers.dev",
    siteBasePath: isLocal ? "/" : "/ai_cluster_project/"
  });

  window.ATLAS_CONFIG = config;

  window.atlasSitePath = function (path) {
    const value = String(path || "/");
    const origin = window.location.origin || new URL(window.location.href).origin;
    const basePath = config.siteBasePath === "/"
      ? ""
      : "/" + config.siteBasePath.split("/").filter(Boolean).join("/");
    const baseRoot = basePath ? basePath + "/" : "/";
    const resolved = new URL(value, origin + baseRoot);

    // Never rewrite external destinations or prefix the repository path twice.
    if (resolved.origin !== origin) return resolved.href;
    if (!basePath) return resolved.pathname + resolved.search + resolved.hash;

    let pathname = resolved.pathname;
    if (pathname === basePath) pathname = baseRoot;
    else if (!pathname.startsWith(baseRoot)) {
      pathname = baseRoot + pathname.replace(/^\/+/, "");
    }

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
    const options = init ? { ...init } : {};
    const rawUrl = typeof input === "string" || input instanceof URL
      ? String(input)
      : input && input.url
        ? input.url
        : String(input);
    const parsed = new URL(rawUrl, window.location.href);

    if (!parsed.pathname.startsWith("/api/")) {
      return nativeFetch(input, init);
    }

    const target = config.apiBaseUrl
      ? config.apiBaseUrl.replace(/\/+$/, "") + parsed.pathname + parsed.search
      : parsed.pathname + parsed.search;

    const sourceHeaders = input instanceof Request ? input.headers : undefined;
    const headers = new Headers(sourceHeaders || undefined);
    new Headers(options.headers || undefined).forEach((value, key) => headers.set(key, value));

    try {
      const token = window.sessionStorage.getItem("atlas_session_token");
      if (token && !headers.has("Authorization")) {
        headers.set("Authorization", "Bearer " + token);
      }
    } catch (_) {}

    options.headers = headers;
    options.credentials = config.apiBaseUrl ? "omit" : "same-origin";

    const response = await nativeFetch(target, options);
    const route = parsed.pathname;

    if (route === "/api/auth/login" && response.ok) {
      try {
        const payload = await response.clone().json();
        if (payload && payload.sessionToken) {
          window.sessionStorage.setItem("atlas_session_token", payload.sessionToken);
        }
      } catch (_) {}
    }

    if (route === "/api/auth/logout") {
      try { window.sessionStorage.removeItem("atlas_session_token"); } catch (_) {}
    }

    return response;
  };

  window.connectAtlasEvents = function () {
    if (isLocal) return new EventSource("/api/stream");
    const listeners = new Map();
    let socket = null;
    let closed = false;
    let reconnectTimer = null;

    const source = {
      onopen: null,
      onerror: null,
      addEventListener(type, callback) {
        if (!listeners.has(type)) listeners.set(type, new Set());
        listeners.get(type).add(callback);
      },
      removeEventListener(type, callback) {
        listeners.get(type)?.delete(callback);
      },
      close() {
        closed = true;
        if (reconnectTimer) clearTimeout(reconnectTimer);
        if (socket) socket.close();
      }
    };

    const dispatch = (type, data) => {
      const event = { data: JSON.stringify(data) };
      for (const callback of listeners.get(type) || []) {
        try { callback(event); } catch (error) { console.error(error); }
      }
    };

    async function connect() {
      if (closed || !config.realtimeUrl) return;
      try {
        const response = await window.fetch("/api/realtime/ticket");
        if (!response.ok) throw new Error("Realtime ticket request failed: " + response.status);
        const result = await response.json();
        if (!result.ticket) throw new Error("Realtime ticket was not returned");

        const wsUrl = config.realtimeUrl.replace(/^http/, "ws").replace(/\/+$/, "")
          + "/connect?ticket=" + encodeURIComponent(result.ticket);
        socket = new WebSocket(wsUrl);

        socket.onopen = (event) => {
          if (typeof source.onopen === "function") source.onopen(event);
        };
        socket.onmessage = (event) => {
          try {
            const message = JSON.parse(event.data);
            if (message && typeof message.event === "string") {
              dispatch(message.event, message.data || {});
            }
          } catch (error) {
            console.error("Invalid Atlas realtime message:", error);
          }
        };
        socket.onerror = (event) => {
          if (typeof source.onerror === "function") source.onerror(event);
        };
        socket.onclose = () => {
          if (!closed) reconnectTimer = setTimeout(connect, 2000);
        };
      } catch (error) {
        if (typeof source.onerror === "function") source.onerror(error);
        if (!closed) reconnectTimer = setTimeout(connect, 3000);
      }
    }

    connect();
    return source;
  };
})();
