import { config } from '../../../src/config';
import { dbManager } from '../../../src/db/database-manager';
import { backfillSearchWordVectors } from '../../../src/jobs/backfill-search-word-vectors';
import { backfillWordVectors } from '../../../src/services/search-word-vectors';

jest.mock('../../../src/utils/logger', () => ({
  logger: { debug: jest.fn(), info: jest.fn(), warn: jest.fn(), error: jest.fn() }
}));

jest.mock('../../../src/config', () => ({
  config: { search: { modelServiceUrl: 'https://model.test' } }
}));

jest.mock('../../../src/db/database-manager', () => ({
  dbManager: { initDataSources: jest.fn(), destroyDataSources: jest.fn() }
}));

jest.mock('../../../src/services/search-word-vectors', () => ({
  backfillWordVectors: jest.fn()
}));

const done = { model: 'm1', words: 3, embedded: 2, failed: 0, removed: 1 };

describe('backfillSearchWordVectors', () => {
  beforeEach(() => {
    jest.mocked(backfillWordVectors).mockReset().mockResolvedValue(done);
    jest.mocked(dbManager.destroyDataSources).mockClear();
    process.exitCode = undefined;
  });

  afterAll(() => {
    process.exitCode = undefined;
  });

  it('runs the backfill and closes the database connections', async () => {
    await backfillSearchWordVectors();

    expect(backfillWordVectors).toHaveBeenCalled();
    expect(dbManager.destroyDataSources).toHaveBeenCalled();
    expect(process.exitCode).toBeUndefined();
  });

  it('exits with an error when any revision failed', async () => {
    jest.mocked(backfillWordVectors).mockResolvedValue({ ...done, failed: 1 });

    await backfillSearchWordVectors();

    expect(process.exitCode).toBe(1);
  });

  it('exits with an error, without running, when the model service has no URL', async () => {
    config.search.modelServiceUrl = '';

    await backfillSearchWordVectors();

    expect(backfillWordVectors).not.toHaveBeenCalled();
    expect(process.exitCode).toBe(1);
    config.search.modelServiceUrl = 'https://model.test';
  });

  it('exits with an error when the backfill stops', async () => {
    jest.mocked(backfillWordVectors).mockRejectedValue(new Error('stopped'));

    await backfillSearchWordVectors();

    expect(process.exitCode).toBe(1);
    expect(dbManager.destroyDataSources).toHaveBeenCalled();
  });
});
