import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { createEmbedder, MAX_TOKENS, meanPool, tokenIds } from '../src/embedder.js';

const BOS = 0;
const EOS = 2;

// A stand-in tokenizer that gives one token per character, numbered from 10.
const fakeTokenizer = {
  encode: (text, options) => {
    assert.deepEqual(options, { add_special_tokens: false });
    return { ids: [...text].map((_, i) => 10 + i) };
  }
};

describe('tokenIds', () => {
  test('puts the start and end tokens around the text', () => {
    assert.deepEqual(tokenIds(fakeTokenizer, 'abc', { bos: BOS, eos: EOS }), [BOS, 10, 11, 12, EOS]);
  });

  test('keeps the first 510 tokens of a long text, so the total is 512', () => {
    const ids = tokenIds(fakeTokenizer, 'x'.repeat(600), { bos: BOS, eos: EOS });
    assert.equal(MAX_TOKENS, 512);
    assert.equal(ids.length, 512);
    assert.equal(ids[0], BOS);
    assert.equal(ids[1], 10);
    assert.equal(ids[510], 10 + 509);
    assert.equal(ids[511], EOS);
  });
});

describe('meanPool', () => {
  test('averages the token vectors, then scales the result to length 1', () => {
    // 2 tokens of 2 dimensions: [3, 0] and [1, 4] average to [2, 2], which scales to [0.7071, 0.7071]
    const v = meanPool(Float32Array.from([3, 0, 1, 4]), 2, 2);
    assert.equal(v.length, 2);
    assert.ok(Math.abs(v[0] - Math.SQRT1_2) < 1e-6);
    assert.ok(Math.abs(v[1] - Math.SQRT1_2) < 1e-6);
  });

  test('refuses an all-zero result rather than give a vector of NaN', () => {
    assert.throws(() => meanPool(new Float32Array(4), 2, 2), /length 0/);
  });
});

describe('createEmbedder', () => {
  test('runs the model once for each text, with no padding, and returns one vector each', async () => {
    const runs = [];
    const session = {
      run: async (feeds) => {
        const ids = feeds.input_ids;
        const mask = feeds.attention_mask;
        runs.push({ dims: ids.dims, ids: Array.from(ids.data, Number), mask: Array.from(mask.data, Number) });
        const length = ids.dims[1];
        // every token's vector is [1, 0, 0], so each text's vector is [1, 0, 0]
        const data = new Float32Array(length * 3);
        for (let i = 0; i < length; i++) data[i * 3] = 1;
        return { last_hidden_state: { dims: [1, length, 3], data } };
      }
    };
    const embedder = createEmbedder({ session, tokenizer: fakeTokenizer, bos: BOS, eos: EOS });

    const vectors = await embedder.embed(['ab', 'abcd']);

    assert.deepEqual(
      runs.map((r) => r.dims),
      [
        [1, 4],
        [1, 6]
      ]
    );
    assert.deepEqual(runs[0].ids, [BOS, 10, 11, EOS]);
    assert.deepEqual(runs[0].mask, [1, 1, 1, 1]);
    assert.equal(vectors.length, 2);
    for (const v of vectors) assert.deepEqual(Array.from(v), [1, 0, 0]);
  });
});
