// A stand-in for src/embed-worker.js. Its model holds the thread for workerData.ms before each vector, as the real
// model does, so tests can check the service still answers while a text is embedded. A text "fail" throws, a text
// "plain" gives a plain list rather than a Float32Array, and a text "crash" stops the worker. With
// workerData.failToLoad, the model doesn't load, and with workerData.exitOnLoad, the worker stops as it loads.
import { workerData } from 'node:worker_threads';

import { serveEmbedder } from '../../src/worker-embedder.js';

const hold = (ms) => {
  const until = Date.now() + ms;
  while (Date.now() < until);
};

serveEmbedder(async () => {
  if (workerData.failToLoad) throw new Error('the test model would not load');
  if (workerData.exitOnLoad) process.exit(5);
  return {
    model: 'blocking-model',
    embed: async (texts) =>
      texts.map((t) => {
        if (t === 'fail') throw new Error('the test model could not embed this');
        if (t === 'crash') process.exit(3);
        if (t === 'plain') return [1, 1];
        hold(workerData.ms ?? 0);
        return Float32Array.from([t.length, 1]);
      })
  };
});
