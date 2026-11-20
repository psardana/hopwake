// Portal monitoring backend: serves a partner portal's monitoring view. It
// asks the measurement API for a system's recent time series and returns
// power figures, and marks the readings it hands to the portal served, by
// system ID alias, through a Hopwake hook when HOPWAKE_OTLP_ENDPOINT is set.
//
//   GET /api/portal/monitoring/{systemId}/power?minutes=5
import http from 'node:http';
import { parseArgs } from 'node:util';
import { Hook } from './hopwake-hook.ts';
import { UPSTREAM_LIMIT, Served, pointJSON, powerJSON, queryGet, readPoints, redirectBody, route, upstreamURL } from './portal.ts';

const env = (key: string, fallback: string) => process.env[key] || fallback;

const options = {
  listen: { type: 'string', default: env('PORTAL_LISTEN', ':8083') },
  api: { type: 'string', default: env('PORTAL_API', 'http://localhost:8081') },
  'series-type': { type: 'string', default: env('PORTAL_SERIES_TYPE', '') },
  help: { type: 'boolean', short: 'h' },
} as const;

function usage(): string {
  return [
    `Usage of ${process.argv[1]}:`,
    '  -api string',
    `    \tmeasurement API base URL (default "${options.api.default}")`,
    '  -listen string',
    `    \tHTTP address (default "${options.listen.default}")`,
    '  -series-type string',
    '    \tmessage type the time series readings started as',
    '',
  ].join('\n');
}

let flags;
try {
  // Go's flag package takes -name as well as --name.
  const args = process.argv.slice(2).map((a) => (/^-[a-z]/.test(a) && a !== '-h' ? '-' + a : a));
  flags = parseArgs({ args, options, strict: true }).values;
} catch (err) {
  process.stderr.write(`${(err as Error).message}\n${usage()}`);
  process.exit(2);
}
if (flags.help) {
  process.stderr.write(usage());
  process.exit(0);
}
const api = flags.api;
const seriesType = flags['series-type'];

// Go's log package: "2006/01/02 15:04:05 message" on stderr.
function log(message: string): void {
  const d = new Date();
  const p = (n: number) => String(n).padStart(2, '0');
  process.stderr.write(`${d.getFullYear()}/${p(d.getMonth() + 1)}/${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())} ${message}\n`);
}

const hook = process.env.HOPWAKE_OTLP_ENDPOINT
  ? new Hook({ tenant: process.env.HOPWAKE_TENANT || 'reference', hop: 'hook:portal.served', service: 'portal-backend' })
  : null;
const served = new Served(hook);

// Go gives a response its length when the whole body fits its 2 KiB
// buffer, and sends it chunked otherwise.
function send(res: http.ServerResponse, status: number, headers: http.OutgoingHttpHeaders, body = ''): void {
  const length = Buffer.byteLength(body);
  res.writeHead(status, length <= 2048 ? { ...headers, 'Content-Length': length } : headers);
  res.end(body);
}

function fail(res: http.ServerResponse, status: number, message: string, headers: http.OutgoingHttpHeaders = {}): void {
  send(res, status, { ...headers, 'Content-Type': 'text/plain; charset=utf-8', 'X-Content-Type-Options': 'nosniff' }, `${message}\n`);
}

// Reads at most limit bytes; a body cut short by an error is what arrived.
async function readLimited(res: Response, limit: number): Promise<Buffer> {
  const chunks: Uint8Array[] = [];
  let n = 0;
  const reader = res.body?.getReader();
  if (!reader) return Buffer.alloc(0);
  try {
    while (n < limit) {
      const { done, value } = await reader.read();
      if (done) break;
      const part = value.subarray(0, limit - n);
      chunks.push(part);
      n += part.length;
    }
  } catch {
    // Go ignores the read error and decodes what it has.
  } finally {
    reader.cancel().catch(() => {});
  }
  return Buffer.concat(chunks);
}

const utf8 = new TextDecoder('utf-8', { ignoreBOM: true });
const text = (bytes: string) => Buffer.from(bytes, 'latin1').toString('utf8');

async function power(res: http.ServerResponse, systemId: string, rawQuery: string): Promise<void> {
  const minutes = queryGet(rawQuery, 'minutes') || '5';
  const target = upstreamURL(api, systemId, minutes);
  if ('error' in target) return fail(res, 502, target.error === 'unavailable' ? 'upstream unavailable' : 'upstream error');
  const signal = AbortSignal.timeout(5000);
  let upstream: Response;
  try {
    upstream = await fetch(target.url, { signal });
  } catch {
    return fail(res, 502, 'upstream unavailable');
  }
  const body = await readLimited(upstream, UPSTREAM_LIMIT);
  const points = upstream.status === 200 ? readPoints(utf8.decode(body)) : null;
  if (points === null) return fail(res, 502, 'upstream error');
  const alias = text(systemId);
  // What was served for each reading goes with its mark while its device is watched.
  for (const p of points) served.markAlias('systemId', alias, seriesType, p.ns, () => pointJSON(p));
  send(res, 200, { 'Content-Type': 'application/json' }, powerJSON(points));
}

const server = http.createServer(async (req, res) => {
  const target = req.url ?? '/';
  const method = req.method ?? 'GET';
  try {
    if (target === '*') {
      return method === 'OPTIONS' ? send(res, 200, {}) : send(res, 400, { Connection: 'close' });
    }
    const r = route(method, target);
    switch (r.kind) {
      case 'power':
        return await power(res, r.systemId, r.rawQuery);
      case 'redirect': {
        const headers: http.OutgoingHttpHeaders = { Location: r.location };
        if (method === 'GET' || method === 'HEAD') headers['Content-Type'] = 'text/html; charset=utf-8';
        return send(res, 307, headers, method === 'GET' ? redirectBody(r.location) : '');
      }
      case 'not-allowed':
        return fail(res, 405, 'Method Not Allowed', { Allow: 'GET, HEAD' });
      case 'not-found':
        return fail(res, 404, '404 page not found');
      case 'bad-request':
        // Go refuses an unparsable request target before routing, with this.
        req.socket.end('HTTP/1.1 400 Bad Request\r\nContent-Type: text/plain; charset=utf-8\r\nConnection: close\r\n\r\n400 Bad Request');
        return;
    }
  } catch (err) {
    log(`${target}: ${(err as Error).message}`);
    if (!res.headersSent) fail(res, 500, 'internal error');
    else res.destroy();
  }
});
server.headersTimeout = 5000;
server.requestTimeout = 0;
server.keepAliveTimeout = 0;

function listenAddress(addr: string): { host?: string; port: number } {
  const i = addr.lastIndexOf(':');
  const host = addr.slice(0, i).replace(/^\[(.*)\]$/, '$1');
  const port = Number(addr.slice(i + 1));
  if (i < 0 || !Number.isInteger(port) || port < 0 || port > 65535) {
    log(`listen tcp ${addr}: address ${addr}: missing port in address`);
    process.exit(1);
  }
  return host === '' ? { port } : { host, port };
}

server.on('error', (err) => {
  log((err as Error).message);
  process.exit(1);
});
log(`portal backend on ${flags.listen}, API ${api}`);
server.listen(listenAddress(flags.listen));

let stopping = false;
async function stop(): Promise<void> {
  if (stopping) return;
  stopping = true;
  server.close();
  await hook?.close();
  process.exit(0);
}
process.on('SIGTERM', stop);
process.on('SIGINT', stop);
