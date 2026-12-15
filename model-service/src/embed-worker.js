// The worker thread that runs the model. src/worker-embedder.js starts it, with the model's folder and threads.
import { workerData } from 'node:worker_threads';

import { loadEmbedder } from './embedder.js';
import { serveEmbedder } from './worker-embedder.js';

serveEmbedder(() => loadEmbedder(workerData));
