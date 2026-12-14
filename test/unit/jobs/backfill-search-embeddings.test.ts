import { config } from '../../../src/config';
import { dbManager } from '../../../src/db/database-manager';
import { backfillSearchEmbeddings } from '../../../src/jobs/backfill-search-embeddings';
import { backfillEmbeddings } from '../../../src/services/search-embeddings';

jest.mock('../../../src/utils/logger', () => ({
  logger: { debug: jest.fn(), info: jest.fn(), warn: jest.fn(), error: jest.fn() }
}));

jest.mock('../../../src/config', () => ({
  config: { search: { modelServiceUrl: 'https://model.test' } }
}));

jest.mock('../../../src/db/database-manager', () => ({
  dbManager: { initDataSources: jest.fn(), destroyDataSources: jest.fn() }
}));

jest.mock('../../../src/services/search-embeddings', () => ({
  backfillEmbeddings: jest.fn()
}));

const done = { model: 'm1', revisions: 3, embedded: 2, failed: 0, removed: 1 };

describe('backfillSearchEmbeddings', () => {
  beforeEach(() => {
    config.search.modelServiceUrl = 'https://model.test';
    jest.mocked(backfillEmbeddings).mockReset().mockResolvedValue(done);
    jest.mocked(dbManager.destroyDataSources).mockClear();
    process.exitCode = undefined;
  });

  afterAll(() => {
    process.exitCode = undefined;
  });

  it('runs the backfill and closes the database connections', async () => {
    await backfillSearchEmbeddings();

    expect(backfillEmbeddings).toHaveBeenCalled();
    expect(dbManager.destroyDataSources).toHaveBeenCalled();
    expect(process.exitCode).toBeUndefined();
  });

  it('exits with an error when any revision failed', async () => {
    jest.mocked(backfillEmbeddings).mockResolvedValue({ ...done, failed: 1 });

    await backfillSearchEmbeddings();

    expect(process.exitCode).toBe(1);
  });

  it('exits with an error when the backfill stops', async () => {
    jest.mocked(backfillEmbeddings).mockRejectedValue(new Error('stopped'));

    await backfillSearchEmbeddings();

    expect(process.exitCode).toBe(1);
    expect(dbManager.destroyDataSources).toHaveBeenCalled();
  });

  it('exits with an error, without starting, when the model service has no URL', async () => {
    config.search.modelServiceUrl = '';

    await backfillSearchEmbeddings();

    expect(backfillEmbeddings).not.toHaveBeenCalled();
    expect(process.exitCode).toBe(1);
  });
});
