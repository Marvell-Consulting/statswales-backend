// Starts the model service. src/settings.js lists its settings.
import { createApp } from './app.js';
import { QUERY_INSTRUCTION } from './embedder.js';
import { readSettings } from './settings.js';
import { startWorkerEmbedder } from './worker-embedder.js';

const log = (entry) => console.log(JSON.stringify({ time: new Date().toISOString(), level: 'info', ...entry }));

// Logs why the service can't run, then stops it, so the container's logs say what went wrong.
const fail = (msg, err) => {
  log({
    level: 'error',
    msg,
    err: String(err?.stack ?? err),
    cause: err?.cause && String(err.cause.stack ?? err.cause)
  });
  process.exit(1);
};

try {
  const { port, modelDir, threads } = readSettings(process.env);

  const started = performance.now();
  // The model runs in a worker thread, so the service can answer /health while it embeds. If the worker stops, the
  // service stops too, and the platform starts it again.
  const embedder = await startWorkerEmbedder({
    workerUrl: new URL('./embed-worker.js', import.meta.url),
    workerData: { dir: modelDir, threads },
    onExit: (err) => fail('the model worker stopped', err)
  });
  // The first embedding is slower, so make it here rather than in a search.
  await embedder.embed([QUERY_INSTRUCTION + 'warm up']);
  const loadMs = Math.round(performance.now() - started);

  const server = createApp({ embedder, model: embedder.model, threads, loadMs, log });
  server.on('error', (err) => fail('the model service stopped with an error', err));
  server.listen(port, () => {
    log({ msg: `model service listening on port ${port}`, model: embedder.model, threads, loadMs });
  });

  // Container Apps sends SIGTERM before it stops a replica. Finish the requests in hand, then stop.
  process.on('SIGTERM', () => {
    log({ msg: 'stopping' });
    server.close(() => process.exit(0));
  });
} catch (err) {
  fail('the model service could not start', err);
}
