import v8 from 'node:v8';

import { logger as parentLogger } from '../utils/logger';
import { getDuckDBMemoryUsage } from './duckdb';

const logger = parentLogger.child({ module: 'MemoryMonitor' });

const MIB = 1024 * 1024;
const toMiB = (bytes: number): number => Math.round(bytes / MIB);

let timer: NodeJS.Timeout | undefined;
let inFlight = false;

// Logs where this process's memory is: the JavaScript heap, memory held outside it, and DuckDB's own share. Comparing
// these with rss over a replica's life shows which of them grows.
export async function logMemoryUsage(): Promise<void> {
  const memory = process.memoryUsage();
  const heap = v8.getHeapStatistics();

  let duckdb;
  try {
    duckdb = await getDuckDBMemoryUsage();
  } catch (err) {
    logger.warn(err, 'Could not read DuckDB memory usage');
  }

  logger.info(
    {
      event: 'memory_usage',
      uptimeMinutes: Math.round(process.uptime() / 60),
      rssMiB: toMiB(memory.rss),
      heapUsedMiB: toMiB(memory.heapUsed),
      heapTotalMiB: toMiB(memory.heapTotal),
      heapLimitMiB: toMiB(heap.heap_size_limit),
      externalMiB: toMiB(memory.external),
      arrayBuffersMiB: toMiB(memory.arrayBuffers),
      duckdbMemoryMiB: duckdb ? toMiB(duckdb.memoryBytes) : null,
      duckdbTemporaryStorageMiB: duckdb ? toMiB(duckdb.temporaryStorageBytes) : null
    },
    'Memory usage'
  );
}

// Skips a tick while the previous one is still running, so a slow DuckDB read can't pile up connections.
const logSafely = (): void => {
  if (inFlight) {
    return;
  }
  inFlight = true;
  logMemoryUsage()
    .catch((err) => logger.warn(err, 'Could not log memory usage'))
    .finally(() => {
      inFlight = false;
    });
};

// An interval of 0 or less turns the monitor off. A value that isn't a number would make setInterval fire every
// millisecond, so it turns the monitor off too. The timer is unref'd so it never keeps the process alive.
export function startMemoryMonitor(intervalMs: number): void {
  if (!Number.isFinite(intervalMs)) {
    logger.warn(`Memory log interval is not a number (${intervalMs}), so memory usage won't be logged`);
    return;
  }
  if (intervalMs <= 0 || timer) {
    return;
  }

  logSafely();
  timer = setInterval(logSafely, intervalMs);
  timer.unref();
}

export function stopMemoryMonitor(): void {
  if (timer) {
    clearInterval(timer);
    timer = undefined;
  }
}
