import { dbManager } from '../../../src/db/database-manager';
import { backfillSearchFilterValues } from '../../../src/jobs/backfill-search-filter-values';
import { backfillFilterValues } from '../../../src/services/search-filter-values';

jest.mock('../../../src/utils/logger', () => ({
  logger: { debug: jest.fn(), info: jest.fn(), warn: jest.fn(), error: jest.fn() }
}));

jest.mock('../../../src/db/database-manager', () => ({
  dbManager: { initDataSources: jest.fn(), destroyDataSources: jest.fn() }
}));

jest.mock('../../../src/services/search-filter-values', () => ({
  backfillFilterValues: jest.fn()
}));

const done = { revisions: 3, copied: 3, failed: 0, removed: 1 };

describe('backfillSearchFilterValues', () => {
  beforeEach(() => {
    jest.mocked(backfillFilterValues).mockReset().mockResolvedValue(done);
    jest.mocked(dbManager.destroyDataSources).mockClear();
    process.exitCode = undefined;
  });

  afterAll(() => {
    process.exitCode = undefined;
  });

  it('runs the backfill and closes the database connections', async () => {
    await backfillSearchFilterValues();

    expect(backfillFilterValues).toHaveBeenCalled();
    expect(dbManager.destroyDataSources).toHaveBeenCalled();
    expect(process.exitCode).toBeUndefined();
  });

  it('exits with an error when any revision failed', async () => {
    jest.mocked(backfillFilterValues).mockResolvedValue({ ...done, failed: 1 });

    await backfillSearchFilterValues();

    expect(process.exitCode).toBe(1);
  });

  it('exits with an error when the backfill stops', async () => {
    jest.mocked(backfillFilterValues).mockRejectedValue(new Error('stopped'));

    await backfillSearchFilterValues();

    expect(process.exitCode).toBe(1);
    expect(dbManager.destroyDataSources).toHaveBeenCalled();
  });
});
