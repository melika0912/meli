import { Readable } from "node:stream";
import { pipeline as streamPipeline } from "node:stream/promises";

export const config = {
  api: { bodyParser: false },
  supportsResponseStreaming: true,
  maxDuration: 60,
};

const BASE_URL = (process.env.TARGET_DOMAIN || "").replace(/\/$/, "");

const FILTERED_HEADERS = new Set([
  "host",
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailer",
  "transfer-encoding",
  "upgrade",
  "forwarded",
  "x-forwarded-host",
  "x-forwarded-proto",
  "x-forwarded-port",
]);

export default async function relayRequest(incomingReq, outgoingRes) {
  if (!BASE_URL) {
    outgoingRes.statusCode = 500;
    return outgoingRes.end("Misconfigured: TARGET_DOMAIN is not set");
  }

  try {
    const fullPath = BASE_URL + incomingReq.url;

    const cleanedHeaders = {};
    let sourceIp = null;

    for (const rawKey of Object.keys(incomingReq.headers)) {
      const lowerKey = rawKey.toLowerCase();
      const headerValue = incomingReq.headers[rawKey];

      if (FILTERED_HEADERS.has(lowerKey)) continue;
      if (lowerKey.startsWith("x-vercel-")) continue;
      if (lowerKey === "x-real-ip") {
        sourceIp = headerValue;
        continue;
      }
      if (lowerKey === "x-forwarded-for") {
        if (!sourceIp) sourceIp = headerValue;
        continue;
      }

      cleanedHeaders[lowerKey] = Array.isArray(headerValue)
        ? headerValue.join(", ")
        : headerValue;
    }

    if (sourceIp) cleanedHeaders["x-forwarded-for"] = sourceIp;

    const httpMethod = incomingReq.method;
    const supportsBody = httpMethod !== "GET" && httpMethod !== "HEAD";

    const requestOptions = { method: httpMethod, headers: cleanedHeaders, redirect: "manual" };
    if (supportsBody) {
      requestOptions.body = Readable.toWeb(incomingReq);
      requestOptions.duplex = "half";
    }

    const backendResponse = await fetch(fullPath, requestOptions);

    outgoingRes.statusCode = backendResponse.status;
    for (const [headerKey, headerVal] of backendResponse.headers) {
      if (headerKey.toLowerCase() === "transfer-encoding") continue;
      try {
        outgoingRes.setHeader(headerKey, headerVal);
      } catch {}
    }

    if (backendResponse.body) {
      await streamPipeline(Readable.fromWeb(backendResponse.body), outgoingRes);
    } else {
      outgoingRes.end();
    }
  } catch (error) {
    console.error("relay error:", error);
    if (!outgoingRes.headersSent) {
      outgoingRes.statusCode = 502;
      outgoingRes.end("Bad Gateway: Tunnel Failed");
    }
  }
}