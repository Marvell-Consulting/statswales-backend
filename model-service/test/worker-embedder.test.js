import assert from 'node:assert/strict';
import { after, before, describe, test } from 'node:test';

import { createApp } from '../src/app.js';
import { startWorkerEmbedder } from '../src/worker-embedder.js';

const workerUrl = new URL('./fixtures/blocking-worker.js', import.meta.url);

const listen = async (embedder) => {
  const server = createApp({ embedder, model: embedder.model, threads: 1, loadMs: 5, log: () => undefined });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  return { server, url: `http://127.0.0.1:${server.address().port}` };
};

describe('the model in a worker thread', () => {
  let embedder;
  let stopped;

  before(async () => {
    stopped = [];
    embedder = await startWorkerEmbedder({ workerUrl, workerData: { ms: 1500 }, onExit: (err) => stopped.push(err) });
  });

  after(() => embedder?.close());

  test('gives the model name and embeds each text, in order', async () => {
    assert.equal(embedder.model, 'blocking-model');
    const quick = await startWorkerEmbedder({ workerUrl, workerData: { ms: 0 }, onExit: () => undefined });
    try {
      const vectors = await quick.embed(['ab', 'abcd']);
      assert.deepEqual(
        vectors.map((v) => Array.from(v)),
        [
          [2, 1],
          [4, 1]
        ]
      );
    } finally {
      await quick.close();
    }
  });

  test('leaves the service free to answer /health while a text is embedded', async () => {
    const { server, url } = await listen(embedder);
    try {
      let embedded = false;
      const embedding = fetch(`${url}/embed`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ kind: 'document', texts: ['a long summary'] })
      }).then((res) => {
        embedded = true;
        return res;
      });
      await new Promise((resolve) => setTimeout(resolve, 200));

      const health = await fetch(`${url}/health`);

      assert.equal(health.status, 200);
      assert.equal(embedded, false, '/health should answer before the text has been embedded');
      assert.equal((await embedding).status, 200);
    } finally {
      server.close();
    }
  });

  test('passes on an error from the model, and carries on', async () => {
    const quick = await startWorkerEmbedder({ workerUrl, workerData: { ms: 0 }, onExit: () => undefined });
    try {
      await assert.rejects(quick.embed(['fail']), /the test model could not embed this/);
      assert.equal((await quick.embed(['abc']))[0][0], 3);
    } finally {
      await quick.close();
    }
  });

  test('passes on a vector it cannot send back as an error, and carries on', async () => {
    const quick = await startWorkerEmbedder({ workerUrl, workerData: { ms: 0 }, onExit: () => undefined });
    try {
      await assert.rejects(quick.embed(['plain']));
      assert.equal((await quick.embed(['abc']))[0][0], 3);
    } finally {
      await quick.close();
    }
  });

  test('says the model worker stopped if it stops while the model loads', async () => {
    await assert.rejects(
      startWorkerEmbedder({ workerUrl, workerData: { exitOnLoad: true }, onExit: () => undefined }),
      /the model worker stopped: exit code 5/
    );
  });

  test('fails the embeddings in hand and later ones, saying it was closed, once it is closed', async () => {
    const quick = await startWorkerEmbedder({ workerUrl, workerData: { ms: 300 }, onExit: () => undefined });
    const inHand = quick.embed(['abc']);
    const closed = quick.close();
    await assert.rejects(quick.embed(['abc']), /the model worker was closed/);
    await assert.rejects(inHand, /the model worker was closed/);
    await closed;
  });

  test('fails to start if the model does not load, keeping the error from the worker', async () => {
    await assert.rejects(
      startWorkerEmbedder({ workerUrl, workerData: { failToLoad: true }, onExit: () => undefined }),
      (err) => /the test model would not load/.test(err.message) && /blocking-worker\.js/.test(err.cause?.stack)
    );
  });

  test('fails the embeddings in hand and says so if the worker stops', async () => {
    const exits = [];
    const quick = await startWorkerEmbedder({ workerUrl, workerData: { ms: 0 }, onExit: (err) => exits.push(err) });
    await assert.rejects(quick.embed(['crash']), /the model worker stopped/);
    assert.equal(exits.length, 1);
    assert.match(String(exits[0].cause), /exit code 3/);
    await assert.rejects(quick.embed(['abc']), /the model worker stopped/);
  });

  test('does not report a stop it was asked for', async () => {
    const exits = [];
    const quick = await startWorkerEmbedder({ workerUrl, workerData: { ms: 0 }, onExit: (err) => exits.push(err) });
    await quick.close();
    assert.deepEqual(exits, []);
    assert.deepEqual(stopped, []);
  });
});
