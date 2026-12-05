import { handleRequest } from "../server.js";

export const config = { api: { bodyParser: false } };

export default async function handler(req, res) {
  const url = new URL(req.url, `http://${req.headers.host || "localhost"}`);
  const routedPath = url.searchParams.get("__atlas_path");
  if (!routedPath) {
    res.writeHead(400, { "Content-Type": "application/json; charset=utf-8" });
    return res.end(JSON.stringify({ error: "Missing routed API path" }));
  }

  url.searchParams.delete("__atlas_path");
  const apiPath = routedPath.split("/").filter(Boolean).join("/");
  req.url = "/api/" + apiPath + (url.search ? url.search : "");
  return handleRequest(req, res);
}
