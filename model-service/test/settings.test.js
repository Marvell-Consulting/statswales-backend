import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { readSettings } from '../src/settings.js';

describe('readSettings', () => {
  test('uses the defaults when nothing is set', () => {
    assert.deepEqual(readSettings({}), { port: 8080, modelDir: '/app/model', threads: 1 });
  });

  test('reads each setting', () => {
    assert.deepEqual(readSettings({ PORT: '8091', MODEL_DIR: '/tmp/model', THREADS: '2' }), {
      port: 8091,
      modelDir: '/tmp/model',
      threads: 2
    });
  });

  for (const [name, env] of [
    ['a port that is not a number', { PORT: 'abc' }],
    ['port 0', { PORT: '0' }],
    ['a port over 65535', { PORT: '70000' }],
    ['a port with a fraction', { PORT: '80.5' }],
    ['0 threads', { THREADS: '0' }],
    ['threads that are not a number', { THREADS: 'two' }]
  ]) {
    test(`refuses ${name}, naming the setting`, () => {
      assert.throws(() => readSettings(env), new RegExp(Object.keys(env)[0]));
    });
  }
});
