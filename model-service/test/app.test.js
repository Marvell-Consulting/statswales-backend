import assert from 'node:assert/strict';
import http from 'node:http';
import { after, before, describe, test } from 'node:test';

import { createApp } from '../src/app.js';
import { QUERY_INSTRUCTION } from '../src/embedder.js';

// A stand-in for the model: each text's vector is [its length, 1], so tests can see which text was embedded.
const fakeEmbedder = (overrides = {}) => {
  const calls = [];
  return {
    calls,
    embed: async (texts) => {
      calls.push(texts);
      return texts.map((t) => Float32Array.from([t.length, 1]));
    },
    ...overrides
  };
};

const start = async (options) => {
  const logs = [];
  const server = createApp({
    model: 'test-model',
    threads: 1,
    loadMs: 5,
    log: (entry) => logs.push(entry),
    ...options
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const url = `http://127.0.0.1:${server.address().port}`;
  return { server, url, logs };
};

const post = (url, body) =>
  fetch(`${url}/embed`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: typeof body === 'string' ? body : JSON.stringify(body)
  });

describe('the model service', () => {
  let embedder;
  let ctx;

  before(async () => {
    embedder = fakeEmbedder();
    ctx = await start({ embedder });
  });

  after(() => ctx.server.close());

  test('says it is up, and which model it runs', async () => {
    const res = await fetch(`${ctx.url}/health`);
    assert.equal(res.status, 200);
    const body = await res.json();
    assert.equal(body.ok, true);
    assert.equal(body.model, 'test-model');
    assert.equal(body.threads, 1);
    assert.equal(typeof body.rssMB, 'number');
  });

  test('embeds a search with the search instruction before it', async () => {
    embedder.calls.length = 0;
    const res = await post(ctx.url, { kind: 'query', texts: ['employment'] });
    assert.equal(res.status, 200);
    const body = await res.json();
    assert.deepEqual(embedder.calls, [[QUERY_INSTRUCTION + 'employment']]);
    assert.equal(body.model, 'test-model');
    assert.deepEqual(body.vectors, [[(QUERY_INSTRUCTION + 'employment').length, 1]]);
    assert.equal(typeof body.ms, 'number');
  });

  test('embeds documents as they are, in the order sent', async () => {
    embedder.calls.length = 0;
    const res = await post(ctx.url, { kind: 'document', texts: ['ab', 'abcd'] });
    assert.equal(res.status, 200);
    assert.deepEqual(embedder.calls, [['ab', 'abcd']]);
    assert.deepEqual((await res.json()).vectors, [
      [2, 1],
      [4, 1]
    ]);
  });

  for (const [name, body] of [
    ['an unknown kind', { kind: 'other', texts: ['a'] }],
    ['no texts', { kind: 'query', texts: [] }],
    ['texts that are not a list', { kind: 'query', texts: 'a' }],
    ['a text that is not a string', { kind: 'query', texts: ['a', 2] }],
    ['more than 100 texts', { kind: 'document', texts: Array(101).fill('a') }],
    ['a body that is not JSON', '{"kind": '],
    ['a body that is JSON but not an object', 'null']
  ]) {
    test(`refuses ${name} with a 400, without embedding anything`, async () => {
      embedder.calls.length = 0;
      const res = await post(ctx.url, body);
      assert.equal(res.status, 400);
      assert.equal(typeof (await res.json()).error, 'string');
      assert.deepEqual(embedder.calls, []);
    });
  }

  test('refuses a body over 5 MB with a 413', async () => {
    embedder.calls.length = 0;
    const res = await post(ctx.url, { kind: 'document', texts: ['x'.repeat(5_000_001)] });
    assert.equal(res.status, 413);
    assert.deepEqual(embedder.calls, []);
  });

  test('answers 404 for anything else', async () => {
    assert.equal((await fetch(`${ctx.url}/embed`)).status, 404);
    assert.equal((await fetch(`${ctx.url}/other`, { method: 'POST' })).status, 404);
  });

  test('answers /health and /embed with a query string too', async () => {
    assert.equal((await fetch(`${ctx.url}/health?check=1`)).status, 200);
    const res = await fetch(`${ctx.url}/embed?from=test`, {
      method: 'POST',
      body: JSON.stringify({ kind: 'query', texts: ['a'] })
    });
    assert.equal(res.status, 200);
  });

  test('refuses more than 100 texts by saying so, whatever the texts are', async () => {
    const res = await post(ctx.url, { kind: 'document', texts: Array(101).fill(2) });
    assert.equal(res.status, 400);
    assert.match((await res.json()).error, /100/);
  });
});

describe('a client that disconnects while sending its body', () => {
  test('is dropped without an error being logged, and the service carries on', async () => {
    const embedder = fakeEmbedder();
    const ctx = await start({ embedder });
    try {
      await new Promise((resolve) => {
        const req = http.request(`${ctx.url}/embed`, { method: 'POST', headers: { 'Content-Length': '1000' } });
        req.on('error', () => resolve());
        req.write('{"kind": "query", ');
        setTimeout(() => {
          req.destroy();
          resolve();
        }, 20);
      });
      await new Promise((resolve) => setTimeout(resolve, 50));
      assert.deepEqual(
        ctx.logs.filter((entry) => entry.level === 'error'),
        []
      );
      assert.equal((await post(ctx.url, { kind: 'query', texts: ['a'] })).status, 200);
      assert.deepEqual(embedder.calls, [[QUERY_INSTRUCTION + 'a']]);
    } finally {
      ctx.server.close();
    }
  });
});

describe('when embedding fails', () => {
  test('answers 500 without the error message, and logs the error', async () => {
    const embedder = fakeEmbedder({
      embed: async () => {
        throw new Error('secret detail');
      }
    });
    const ctx = await start({ embedder });
    try {
      const res = await post(ctx.url, { kind: 'query', texts: ['a'] });
      assert.equal(res.status, 500);
      const text = await res.text();
      assert.ok(!text.includes('secret detail'));
      assert.ok(ctx.logs.some((entry) => entry.level === 'error' && String(entry.err).includes('secret detail')));
    } finally {
      ctx.server.close();
    }
  });
});

describe('several requests at once', () => {
  test('are embedded one at a time, so memory use stays predictable', async () => {
    let running = 0;
    let most = 0;
    const embedder = fakeEmbedder({
      embed: async (texts) => {
        running += 1;
        most = Math.max(most, running);
        await new Promise((resolve) => setTimeout(resolve, 20));
        running -= 1;
        return texts.map(() => Float32Array.from([1]));
      }
    });
    const ctx = await start({ embedder });
    try {
      const results = await Promise.all([1, 2, 3].map(() => post(ctx.url, { kind: 'query', texts: ['a'] })));
      assert.deepEqual(
        results.map((r) => r.status),
        [200, 200, 200]
      );
      assert.equal(most, 1);
    } finally {
      ctx.server.close();
    }
  });

  test('get a 503 once too many are waiting, without being embedded', async () => {
    let release;
    const gate = new Promise((resolve) => (release = resolve));
    const embedder = fakeEmbedder({
      embed: async (texts) => {
        await gate;
        embedder.calls.push(texts);
        return texts.map(() => Float32Array.from([1]));
      }
    });
    const ctx = await start({ embedder, maxWaiting: 2 });
    // if nothing is refused, open the gate anyway, so the test fails rather than waits for ever
    const safety = setTimeout(() => release(), 1000);
    try {
      // 1 being embedded and 2 waiting
      const accepted = ['a', 'b', 'c'].map((t) => post(ctx.url, { kind: 'document', texts: [t] }));
      await new Promise((resolve) => setTimeout(resolve, 50));
      const refused = await post(ctx.url, { kind: 'document', texts: ['d'] });
      assert.equal(refused.status, 503);
      release();
      assert.deepEqual(
        (await Promise.all(accepted)).map((r) => r.status),
        [200, 200, 200]
      );
      assert.deepEqual(embedder.calls, [['a'], ['b'], ['c']]);
      // once the queue has emptied, requests are accepted again
      assert.equal((await post(ctx.url, { kind: 'document', texts: ['e'] })).status, 200);
    } finally {
      clearTimeout(safety);
      ctx.server.close();
    }
  });

  test('a failed request does not stop the next one', async () => {
    let first = true;
    const embedder = fakeEmbedder({
      embed: async (texts) => {
        if (first) {
          first = false;
          throw new Error('boom');
        }
        return texts.map(() => Float32Array.from([1]));
      }
    });
    const ctx = await start({ embedder });
    try {
      const [a, b] = await Promise.all([
        post(ctx.url, { kind: 'query', texts: ['a'] }),
        post(ctx.url, { kind: 'query', texts: ['b'] })
      ]);
      assert.equal(a.status, 500);
      assert.equal(b.status, 200);
    } finally {
      ctx.server.close();
    }
  });
});
