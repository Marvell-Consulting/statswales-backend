// The model service's HTTP API.
//
// GET  /health  {"ok": true, "model": ..., "threads": ..., "loadMs": ..., "rssMB": ..., "peakRssMB": ...}
// POST /embed   {"kind": "query", "texts": ["..."]}     searches, which get the search instruction before them
//               {"kind": "document", "texts": ["..."]}  dataset text, embedded as it is
//   returns     {"model": ..., "vectors": [[1,024 numbers], ...], "ms": time spent embedding}
import http from 'node:http';

import { QUERY_INSTRUCTION } from './embedder.js';

const MAX_BODY_BYTES = 5_000_000;
const MAX_TEXTS = 100;
// How many requests may wait while another is embedded. Each holds its body, so this bounds the memory they use.
const MAX_WAITING = 20;
const KINDS = ['query', 'document'];

const mb = () => Math.round(process.memoryUsage().rss / 2 ** 20);

class BadRequest extends Error {}
class ClientGone extends Error {}

// Reads the body as JSON. It reads all of a body that is too large before refusing it, so the client gets the 413
// rather than a reset connection. It joins the bytes before decoding them, so a Welsh letter split across 2 chunks
// isn't broken. If the client disconnects before it has sent the body, there is no one to answer.
const readJson = async (req) => {
  const chunks = [];
  let bytes = 0;
  try {
    for await (const chunk of req) {
      bytes += chunk.length;
      if (bytes <= MAX_BODY_BYTES) chunks.push(chunk);
    }
  } catch {
    throw new ClientGone();
  }
  if (bytes > MAX_BODY_BYTES) return { tooLarge: true };
  try {
    return { body: JSON.parse(Buffer.concat(chunks).toString('utf8')) };
  } catch {
    throw new BadRequest('the body is not JSON');
  }
};

const validate = (body) => {
  const { kind, texts } = body ?? {};
  if (!KINDS.includes(kind)) throw new BadRequest('kind must be query or document');
  if (!Array.isArray(texts) || texts.length === 0) throw new BadRequest('texts must be a list of strings');
  if (texts.length > MAX_TEXTS) throw new BadRequest(`send at most ${MAX_TEXTS} texts at a time`);
  if (texts.some((t) => typeof t !== 'string')) throw new BadRequest('texts must be a list of strings');
  return { kind, texts };
};

export const createApp = ({ embedder, model, threads, loadMs, log, maxWaiting = MAX_WAITING }) => {
  let peakRssMB = mb();
  // Embeddings are made one request at a time, and at most maxWaiting requests wait behind the one being embedded,
  // so the memory held by requests waiting to be embedded has a limit.
  let queue = Promise.resolve();
  let inHand = 0;
  const oneAtATime = (work) => {
    inHand += 1;
    const result = queue.then(work).finally(() => {
      inHand -= 1;
    });
    queue = result.catch(() => undefined);
    return result;
  };

  const send = (res, status, body) => {
    if (res.destroyed) return;
    res.writeHead(status, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(body));
  };

  const embed = async (req, res) => {
    const { body, tooLarge } = await readJson(req);
    if (tooLarge) return send(res, 413, { error: `the body is over ${MAX_BODY_BYTES} bytes` });
    const { kind, texts } = validate(body);
    if (inHand > maxWaiting) return send(res, 503, { error: 'too many requests are waiting, try again shortly' });
    const input = kind === 'query' ? texts.map((t) => QUERY_INSTRUCTION + t) : texts;
    const { vectors, ms } = await oneAtATime(async () => {
      const started = performance.now();
      const result = await embedder.embed(input);
      return { vectors: result, ms: performance.now() - started };
    });
    peakRssMB = Math.max(peakRssMB, mb());
    return send(res, 200, { model, vectors: vectors.map((v) => Array.from(v)), ms: Math.round(ms * 10) / 10 });
  };

  return http.createServer(async (req, res) => {
    try {
      const { pathname } = new URL(req.url, 'http://localhost');
      if (req.method === 'GET' && pathname === '/health') {
        return send(res, 200, { ok: true, model, threads, loadMs, rssMB: mb(), peakRssMB });
      }
      if (req.method === 'POST' && pathname === '/embed') return await embed(req, res);
      return send(res, 404, { error: 'not found' });
    } catch (err) {
      if (err instanceof ClientGone) return undefined;
      if (err instanceof BadRequest) return send(res, 400, { error: err.message });
      log({ level: 'error', msg: 'embedding failed', err: String(err?.stack ?? err) });
      return send(res, 500, { error: 'embedding failed' });
    }
  });
};
