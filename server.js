const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 10000;
const TARGET_HOST = "generativelanguage.googleapis.com";

const server = http.createServer(async (req, res) => {
  if (req.url === "/") {
    res.writeHead(200, { "Content-Type": "text/plain" });
    res.end("Gemini Live & REST Proxy on Render is active!");
    return;
  }

  if (req.method === "OPTIONS") {
    res.writeHead(204, {
      "Access-Control-Allow-Origin": "*",
      "Access-Control-Allow-Methods": "GET, POST, PUT, DELETE, OPTIONS",
      "Access-Control-Allow-Headers":
        "Content-Type, Authorization, x-goog-api-key, x-goog-api-client",
    });
    res.end();
    return;
  }

  try {
    const targetUrl = `https://${TARGET_HOST}${req.url}`;
    const headers = {};
    for (const key of [
      "content-type",
      "accept",
      "authorization",
      "x-goog-api-key",
      "x-goog-api-client",
    ]) {
      if (req.headers[key]) headers[key] = req.headers[key];
    }

    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const body =
      chunks.length > 0 && req.method !== "GET" && req.method !== "HEAD"
        ? Buffer.concat(chunks)
        : undefined;

    const upstream = await fetch(targetUrl, {
      method: req.method,
      headers,
      body,
    });
    const resHeaders = { "Access-Control-Allow-Origin": "*" };
    const ct = upstream.headers.get("content-type");
    if (ct) resHeaders["Content-Type"] = ct;

    res.writeHead(upstream.status, resHeaders);
    res.end(Buffer.from(await upstream.arrayBuffer()));
  } catch (err) {
    res.writeHead(502, { "Content-Type": "text/plain" });
    res.end("Proxy error: " + err.message);
  }
});

const wss = new WebSocket.Server({ noServer: true });

server.on("upgrade", (req, socket, head) => {
  wss.handleUpgrade(req, socket, head, (clientWs) => {
    const upstreamWs = new WebSocket(`wss://${TARGET_HOST}${req.url}`);
    const pending = [];

    upstreamWs.on("open", () => {
      while (pending.length > 0) {
        const { data, isBinary } = pending.shift();
        upstreamWs.send(data, { binary: isBinary });
      }
    });

    clientWs.on("message", (data, isBinary) => {
      if (upstreamWs.readyState === WebSocket.OPEN) {
        upstreamWs.send(data, { binary: isBinary });
      } else if (upstreamWs.readyState === WebSocket.CONNECTING) {
        pending.push({ data, isBinary });
      }
    });

    upstreamWs.on("message", (data, isBinary) => {
      if (clientWs.readyState === WebSocket.OPEN) {
        clientWs.send(data, { binary: isBinary });
      }
    });

    const closeBoth = () => {
      if (clientWs.readyState === WebSocket.OPEN) clientWs.close();
      if (upstreamWs.readyState === WebSocket.OPEN) upstreamWs.close();
    };

    clientWs.on("close", closeBoth);
    upstreamWs.on("close", closeBoth);
    clientWs.on("error", closeBoth);
    upstreamWs.on("error", closeBoth);
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Proxy listening on port ${PORT}`);
});
