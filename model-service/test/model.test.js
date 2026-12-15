// Runs the real model, so only when MODEL_DIR points at the model files. CI doesn't have them, so it skips this.
import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { describe, test } from 'node:test';

import { loadEmbedder, QUERY_INSTRUCTION } from '../src/embedder.js';
import { startWorkerEmbedder } from '../src/worker-embedder.js';

const dir = process.env.MODEL_DIR;
const skip = !dir || !existsSync(dir) ? 'MODEL_DIR is not set to the model files' : false;

describe('the real model', { skip }, () => {
  test('gives 1,024 numbers of length 1, and finds a related dataset closer than an unrelated one', async () => {
    const embedder = await loadEmbedder({ dir, threads: 1 });
    assert.equal(typeof embedder.model, 'string');

    const [search] = await embedder.embed([QUERY_INSTRUCTION + 'people in work']);
    const [related, unrelated] = await embedder.embed([
      'Employment rate by local authority. The percentage of people aged 16 to 64 who are in work.',
      'Hospital waiting times. The number of patients waiting for treatment, by health board.'
    ]);

    assert.equal(search.length, 1024);
    const dot = (a, b) => a.reduce((sum, x, i) => sum + x * b[i], 0);
    assert.ok(Math.abs(dot(search, search) - 1) < 1e-4);
    assert.ok(dot(search, related) > dot(search, unrelated));
  });

  test('gives the same vectors in the worker thread as on the main thread', async () => {
    const texts = ['Employment rate by local authority.', QUERY_INSTRUCTION + 'people in work'];
    const direct = await (await loadEmbedder({ dir, threads: 1 })).embed(texts);
    const worker = await startWorkerEmbedder({
      workerUrl: new URL('../src/embed-worker.js', import.meta.url),
      workerData: { dir, threads: 1 },
      onExit: () => undefined
    });
    try {
      const inWorker = await worker.embed(texts);
      assert.deepEqual(
        inWorker.map((v) => Array.from(v)),
        direct.map((v) => Array.from(v))
      );
    } finally {
      await worker.close();
    }
  });
});
