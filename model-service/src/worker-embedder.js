// Runs the model in a worker thread. onnxruntime-node runs a model on the thread that calls it, so on the main
// thread a long text would stop the service answering anything, /health included, until it was embedded. On a small
// share of a processor that can take longer than the health checks wait, and the platform then restarts the service.
import { parentPort, Worker } from 'node:worker_threads';

// The main thread's side. Starts the worker, waits for its model to load, and sends it texts to embed. If the worker
// stops unexpectedly, the embeddings in hand and any later ones fail, and onExit is called once, so the service can
// stop and be restarted.
export const startWorkerEmbedder = ({ workerUrl, workerData, onExit }) =>
  new Promise((resolve, reject) => {
    const worker = new Worker(workerUrl, { workerData });
    const pending = new Map();
    let nextId = 0;
    let ready = false;
    let closing = false;
    let stopped;

    // Fails the embeddings in hand and any later ones with err. Before the model is ready, it fails the start
    // instead. onExit is called only for a stop the service didn't ask for.
    const settle = (err) => {
      if (stopped) return;
      stopped = err;
      for (const { reject: fail } of pending.values()) fail(stopped);
      pending.clear();
      if (!ready) reject(stopped);
      else if (!closing) onExit(stopped);
    };
    // Keeps the worker's own error as the cause, so its stack reaches the log.
    const stop = (err) => settle(new Error(`the model worker stopped: ${err?.message ?? err}`, { cause: err }));

    worker.on('error', stop);
    // A message from the worker that can't be read would leave its embedding, or the start, waiting for ever.
    worker.on('messageerror', stop);
    worker.on('exit', (code) => stop(new Error(`exit code ${code}`)));
    worker.on('message', (message) => {
      if (message.type === 'ready') {
        ready = true;
        return resolve({ model: message.model, embed, close });
      }
      if (message.type === 'failed') {
        const err = new Error(message.error);
        if (message.stack) err.stack = message.stack;
        return stop(err);
      }
      const call = pending.get(message.id);
      if (!call) return;
      pending.delete(message.id);
      if (message.error) call.reject(new Error(message.error));
      else call.resolve(message.vectors);
    });

    const embed = (texts) =>
      new Promise((resolveEmbed, rejectEmbed) => {
        if (stopped) return rejectEmbed(stopped);
        const id = nextId++;
        pending.set(id, { resolve: resolveEmbed, reject: rejectEmbed });
        worker.postMessage({ id, texts });
      });

    const close = async () => {
      closing = true;
      settle(new Error('the model worker was closed'));
      await worker.terminate();
    };
  });

// The worker's side. Loads the model, says it is ready, then embeds each set of texts it is sent and sends back the
// vectors or the error. The app sends one set at a time (app.js), and the model holds the thread while it embeds.
export const serveEmbedder = async (load) => {
  let embedder;
  try {
    embedder = await load();
  } catch (err) {
    parentPort.postMessage({ type: 'failed', error: err?.message ?? String(err), stack: err?.stack });
    return;
  }
  parentPort.postMessage({ type: 'ready', model: embedder.model });
  parentPort.on('message', async ({ id, texts }) => {
    try {
      const vectors = await embedder.embed(texts);
      parentPort.postMessage(
        { id, vectors },
        vectors.map((v) => v.buffer)
      );
    } catch (err) {
      parentPort.postMessage({ id, error: err?.message ?? String(err) });
    }
  });
};
