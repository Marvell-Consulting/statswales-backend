// Starts the model service. Settings, all optional:
//   PORT       the port to listen on, 8080 by default
//   MODEL_DIR  the folder holding the model files, /app/model by default (where the Docker image puts them)
//   THREADS    the processor threads the model uses for each embedding, 1 by default
import { createApp } from './app.js';
import { loadEmbedder, QUERY_INSTRUCTION } from './embedder.js';

const log = (entry) => console.log(JSON.stringify({ time: new Date().toISOString(), level: 'info', ...entry }));

const PORT = Number(process.env.PORT ?? 8080);
const MODEL_DIR = process.env.MODEL_DIR ?? '/app/model';
const THREADS = Number(process.env.THREADS ?? 1);

const started = performance.now();
const embedder = await loadEmbedder({ dir: MODEL_DIR, threads: THREADS });
// The first embedding is slower, so make it here rather than in a search.
await embedder.embed([QUERY_INSTRUCTION + 'warm up']);
const loadMs = Math.round(performance.now() - started);

const server = createApp({ embedder, model: embedder.model, threads: THREADS, loadMs, log });
server.listen(PORT, () => {
  log({ msg: `model service listening on port ${PORT}`, model: embedder.model, threads: THREADS, loadMs });
});

// Container Apps sends SIGTERM before it stops a replica. Finish the requests in hand, then stop.
process.on('SIGTERM', () => {
  log({ msg: 'stopping' });
  server.close(() => process.exit(0));
});
