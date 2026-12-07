import { ensureWorkerDataSources } from '../../helpers/reset-database';
import { acquireDuckDB, getDuckDBMemoryUsage } from '../../../src/services/duckdb';

describe('getDuckDBMemoryUsage', () => {
  beforeAll(async () => {
    await ensureWorkerDataSources();
  });

  // One test, so the check before DuckDB starts can't run after another test has started it.
  test("returns undefined until DuckDB has started, then reports DuckDB's memory", async () => {
    expect(await getDuckDBMemoryUsage()).toBeUndefined();
    expect(await getDuckDBMemoryUsage()).toBeUndefined();

    const { duckdb, releaseDuckDB } = await acquireDuckDB();
    try {
      await duckdb.run('CREATE TEMP TABLE memory_check AS SELECT range AS n FROM range(100000);');
    } finally {
      releaseDuckDB();
    }

    const usage = await getDuckDBMemoryUsage();

    expect(usage).toBeDefined();
    expect(usage!.memoryBytes).toBeGreaterThanOrEqual(0);
    expect(usage!.temporaryStorageBytes).toBeGreaterThanOrEqual(0);
    expect(Number.isFinite(usage!.memoryBytes)).toBe(true);
  });
});
