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
const KINDS = ['query', 'document'];

const mb = () => Math.round(process.memoryUsage().rss / 2 ** 20);

class BadRequest extends Error {}

// Reads the body as JSON. It reads all of a body that is too large before refusing it, so the client gets the 413
// rather than a reset connection. It joins the bytes before decoding them, so a Welsh letter split across 2 chunks
// isn't broken.
const readJson = async (req) => {
  const chunks = [];
  let bytes = 0;
  for await (const chunk of req) {
    bytes += chunk.length;
    if (bytes <= MAX_BODY_BYTES) chunks.push(chunk);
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
  if (!Array.isArray(texts) || texts.length === 0 || texts.some((t) => typeof t !== 'string')) {
    throw new BadRequest('texts must be a list of strings');
  }
  if (texts.length > MAX_TEXTS) throw new BadRequest(`send at most ${MAX_TEXTS} texts at a time`);
  return { kind, texts };
};

export const createApp = ({ embedder, model, threads, loadMs, log }) => {
  let peakRssMB = mb();
  // Embeddings are made one request at a time, so memory use doesn't grow with the number of requests waiting.
  let queue = Promise.resolve();
  const oneAtATime = (work) => {
    const result = queue.then(work);
    queue = result.catch(() => undefined);
    return result;
  };

  const send = (res, status, body) => {
    res.writeHead(status, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(body));
  };

  const embed = async (req, res) => {
    const { body, tooLarge } = await readJson(req);
    if (tooLarge) return send(res, 413, { error: `the body is over ${MAX_BODY_BYTES} bytes` });
    const { kind, texts } = validate(body);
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
      if (req.method === 'GET' && req.url === '/health') {
        return send(res, 200, { ok: true, model, threads, loadMs, rssMB: mb(), peakRssMB });
      }
      if (req.method === 'POST' && req.url === '/embed') return await embed(req, res);
      return send(res, 404, { error: 'not found' });
    } catch (err) {
      if (err instanceof BadRequest) return send(res, 400, { error: err.message });
      log({ level: 'error', msg: 'embedding failed', err: String(err?.stack ?? err) });
      return send(res, 500, { error: 'embedding failed' });
    }
  });
};
