import crypto from "node:crypto";
import http from "node:http";

function md5Etag(buf) {
  return `"${crypto.createHash("md5").update(buf).digest("hex")}"`;
}

function xmlEscape(s) {
  return String(s)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&apos;");
}

function normalizeEtag(v) {
  return (v ?? "").trim().replace(/^W\//, "");
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => resolve(Buffer.concat(chunks)));
    req.on("error", reject);
  });
}

function parseBucketKey(pathname) {
  const clean = pathname.replace(/^\/+/, "");
  const slash = clean.indexOf("/");
  if (slash === -1) {
    return { bucket: clean, key: "" };
  }
  return {
    bucket: decodeURIComponent(clean.slice(0, slash)),
    key: clean
      .slice(slash + 1)
      .split("/")
      .map((seg) => decodeURIComponent(seg))
      .join("/"),
  };
}

/**
 * Lightweight zero-Docker S3-compatible HTTP server implementing path-style:
 * GET, HEAD, PUT (If-Match / If-None-Match: *), GET Range, GET If-None-Match,
 * DELETE, ListObjectsV2 XML, and /__admin/{backdate,export,stats} endpoints.
 */
export function startS3MockServer(port = 0) {
  /** @type {Map<string, Map<string, { data: Buffer, etag: string, lastModifiedMs: number }>>} */
  const buckets = new Map();
  const stats = { gets: 0, rangeGets: 0, heads: 0, puts: 0, deletes: 0, lists: 0, fenced: 0 };
  /** @type {{ remaining: number, status: number, method: string | null }} */
  const faultState = { remaining: 0, status: 500, method: null };

  function getBucket(name) {
    let b = buckets.get(name);
    if (!b) {
      b = new Map();
      buckets.set(name, b);
    }
    return b;
  }

  const server = http.createServer(async (req, res) => {
    try {
      const url = new URL(req.url ?? "/", "http://127.0.0.1");
      const pathname = url.pathname;

      // Admin endpoints for conformance orchestration.
      if (pathname === "/__admin/stats" && req.method === "GET") {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify(stats));
        return;
      }

      if (pathname === "/__admin/fault" && req.method === "POST") {
        const body = JSON.parse((await readBody(req)).toString("utf8") || "{}");
        faultState.remaining = Number(body.count ?? 0);
        faultState.status = Number(body.status ?? 500);
        faultState.method = body.method ?? null;
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify(faultState));
        return;
      }

      if (pathname === "/__admin/backdate" && req.method === "POST") {
        const body = JSON.parse((await readBody(req)).toString("utf8") || "{}");
        const bucket = buckets.get(body.bucket);
        const prefix = body.prefix ?? "";
        const tsMs = Number(body.tsMs ?? 1000);
        let updated = 0;
        if (bucket) {
          for (const [k, obj] of bucket.entries()) {
            if (k.startsWith(prefix)) {
              obj.lastModifiedMs = tsMs;
              updated += 1;
            }
          }
        }
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ updated }));
        return;
      }

      if (pathname === "/__admin/export" && req.method === "GET") {
        const bucketName = url.searchParams.get("bucket") ?? "";
        const prefix = url.searchParams.get("prefix") ?? "";
        const bucket = buckets.get(bucketName);
        const objects = [];
        if (bucket) {
          for (const [key, obj] of bucket.entries()) {
            if (key.startsWith(prefix)) {
              objects.push({
                key,
                etag: obj.etag,
                lastModifiedMs: obj.lastModifiedMs,
                dataBase64: obj.data.toString("base64"),
              });
            }
          }
        }
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ bucket: bucketName, objects }));
        return;
      }

      const { bucket: bucketName, key } = parseBucketKey(pathname);
      if (!bucketName) {
        res.writeHead(400, { "content-type": "text/plain" });
        res.end("missing bucket");
        return;
      }

      // Optional fault injection for resilience tests.
      if (
        faultState.remaining > 0 &&
        (faultState.method === null || faultState.method === req.method)
      ) {
        faultState.remaining -= 1;
        res.writeHead(faultState.status, { "content-type": "application/xml" });
        res.end(
          `<Error><Code>${faultState.status === 429 ? "SlowDown" : "InternalError"}</Code></Error>`,
        );
        return;
      }

      // ListObjectsV2 (with ContinuationToken pagination support)
      if (req.method === "GET" && key === "" && url.searchParams.get("list-type") === "2") {
        stats.lists += 1;
        const prefix = url.searchParams.get("prefix") ?? "";
        const delimiter = url.searchParams.get("delimiter") ?? "";
        const maxKeys = Math.max(1, Number(url.searchParams.get("max-keys") ?? "1000"));
        const continuationToken = url.searchParams.get("continuation-token");
        const startIdx = continuationToken ? Number(continuationToken) || 0 : 0;
        const bucket = buckets.get(bucketName);
        const allItems = [];
        const commonPrefixes = new Set();

        if (bucket) {
          const keys = Array.from(bucket.keys())
            .filter((k) => k.startsWith(prefix))
            .sort();
          for (const k of keys) {
            if (delimiter) {
              const rest = k.slice(prefix.length);
              const idx = rest.indexOf(delimiter);
              if (idx !== -1) {
                commonPrefixes.add(prefix + rest.slice(0, idx + delimiter.length));
                continue;
              }
            }
            allItems.push(k);
          }
        }

        const pageKeys = allItems.slice(startIdx, startIdx + maxKeys);
        const nextIdx = startIdx + pageKeys.length;
        const isTruncated = nextIdx < allItems.length;
        const contents = pageKeys.map((k) => {
          const obj = bucket.get(k);
          return `<Contents><Key>${xmlEscape(k)}</Key><LastModified>${new Date(
            obj.lastModifiedMs,
          ).toISOString()}</LastModified><ETag>${xmlEscape(obj.etag)}</ETag><Size>${
            obj.data.length
          }</Size></Contents>`;
        });

        const cpXml = Array.from(commonPrefixes)
          .sort()
          .map((p) => `<CommonPrefixes><Prefix>${xmlEscape(p)}</Prefix></CommonPrefixes>`)
          .join("");
        const tokenXml = isTruncated
          ? `<NextContinuationToken>${nextIdx}</NextContinuationToken>`
          : "";
        const xml = `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>${xmlEscape(
          bucketName,
        )}</Name><Prefix>${xmlEscape(
          prefix,
        )}</Prefix><IsTruncated>${isTruncated}</IsTruncated>${tokenXml}<KeyCount>${
          contents.length
        }</KeyCount>${contents.join("")}${cpXml}</ListBucketResult>`;
        res.writeHead(200, { "content-type": "application/xml" });
        res.end(xml);
        return;
      }

      if (req.method === "PUT") {
        const bucket = getBucket(bucketName);
        const existing = bucket.get(key);
        const ifNoneMatch = req.headers["if-none-match"];
        const ifMatch = req.headers["if-match"];

        if (ifNoneMatch === "*" && existing) {
          stats.fenced += 1;
          res.writeHead(412, { "content-type": "application/xml" });
          res.end("<Error><Code>PreconditionFailed</Code></Error>");
          return;
        }
        if (ifMatch !== undefined) {
          if (!existing || normalizeEtag(existing.etag) !== normalizeEtag(String(ifMatch))) {
            stats.fenced += 1;
            res.writeHead(412, { "content-type": "application/xml" });
            res.end("<Error><Code>PreconditionFailed</Code></Error>");
            return;
          }
        }

        const body = await readBody(req);
        const etag = md5Etag(body);
        bucket.set(key, {
          data: body,
          etag,
          lastModifiedMs: Date.now(),
        });
        stats.puts += 1;
        res.writeHead(200, { ETag: etag, "Content-Length": "0" });
        res.end();
        return;
      }

      if (req.method === "HEAD") {
        stats.heads += 1;
        const obj = buckets.get(bucketName)?.get(key);
        if (!obj) {
          res.writeHead(404);
          res.end();
          return;
        }
        res.writeHead(200, {
          ETag: obj.etag,
          "Content-Length": String(obj.data.length),
          "Last-Modified": new Date(obj.lastModifiedMs).toUTCString(),
        });
        res.end();
        return;
      }

      if (req.method === "GET") {
        const obj = buckets.get(bucketName)?.get(key);
        if (!obj) {
          res.writeHead(404, { "content-type": "application/xml" });
          res.end("<Error><Code>NoSuchKey</Code></Error>");
          return;
        }

        const ifNoneMatch = req.headers["if-none-match"];
        if (
          ifNoneMatch &&
          normalizeEtag(String(ifNoneMatch)) === normalizeEtag(obj.etag)
        ) {
          res.writeHead(304, {
            ETag: obj.etag,
            "Last-Modified": new Date(obj.lastModifiedMs).toUTCString(),
          });
          res.end();
          return;
        }

        const rangeHeader = req.headers.range;
        if (rangeHeader) {
          const match = /^bytes=(\d+)-(\d*)$/.exec(String(rangeHeader).trim());
          if (!match) {
            res.writeHead(416);
            res.end();
            return;
          }
          const start = Number(match[1]);
          const end = match[2] === "" ? obj.data.length - 1 : Math.min(Number(match[2]), obj.data.length - 1);
          if (start > end || start >= obj.data.length) {
            res.writeHead(416, { "Content-Range": `bytes */${obj.data.length}` });
            res.end();
            return;
          }
          const slice = obj.data.subarray(start, end + 1);
          stats.rangeGets += 1;
          res.writeHead(206, {
            ETag: obj.etag,
            "Content-Length": String(slice.length),
            "Content-Range": `bytes ${start}-${end}/${obj.data.length}`,
            "Last-Modified": new Date(obj.lastModifiedMs).toUTCString(),
          });
          res.end(slice);
          return;
        }

        stats.gets += 1;
        res.writeHead(200, {
          ETag: obj.etag,
          "Content-Length": String(obj.data.length),
          "Last-Modified": new Date(obj.lastModifiedMs).toUTCString(),
        });
        res.end(obj.data);
        return;
      }

      if (req.method === "DELETE") {
        stats.deletes += 1;
        buckets.get(bucketName)?.delete(key);
        res.writeHead(204);
        res.end();
        return;
      }

      // S3 batch DeleteObjects: POST /<bucket>?delete
      if (req.method === "POST" && key === "" && url.searchParams.has("delete")) {
        const xmlBody = (await readBody(req)).toString("utf8");
        const bucket = buckets.get(bucketName);
        const deleted = [];
        for (const m of xmlBody.matchAll(/<Key>([^<]+)<\/Key>/g)) {
          const k = m[1]
            .replaceAll("&lt;", "<")
            .replaceAll("&gt;", ">")
            .replaceAll("&quot;", '"')
            .replaceAll("&apos;", "'")
            .replaceAll("&amp;", "&");
          bucket?.delete(k);
          stats.deletes += 1;
          deleted.push(`<Deleted><Key>${xmlEscape(k)}</Key></Deleted>`);
        }
        res.writeHead(200, { "content-type": "application/xml" });
        res.end(`<?xml version="1.0" encoding="UTF-8"?><DeleteResult>${deleted.join("")}</DeleteResult>`);
        return;
      }

      res.writeHead(405);
      res.end();
    } catch (err) {
      res.writeHead(500, { "content-type": "text/plain" });
      res.end(err instanceof Error ? err.message : String(err));
    }
  });

  return new Promise((resolve, reject) => {
    server.on("error", reject);
    server.listen(port, "127.0.0.1", () => {
      const addr = server.address();
      resolve({
        url: `http://127.0.0.1:${addr.port}`,
        stats,
        close: () =>
          new Promise((resClose, rejClose) =>
            server.close((e) => (e ? rejClose(e) : resClose())),
          ),
      });
    });
  });
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const port = Number(process.env.PORT ?? "9000");
  const srv = await startS3MockServer(port);
  console.log(`S3 mock server listening at ${srv.url}`);
}
