import { loadSearchWords } from '../../../src/jobs/load-search-words';
import { loadEnglishWords, loadWelshWordForms } from '../../../src/services/search-words';

jest.mock('../../../src/utils/logger', () => ({
  logger: { debug: jest.fn(), info: jest.fn(), warn: jest.fn(), error: jest.fn() }
}));

jest.mock('../../../src/db/database-manager', () => ({
  dbManager: { initDataSources: jest.fn(), destroyDataSources: jest.fn() }
}));

jest.mock('../../../src/services/search-words', () => ({
  loadWelshWordForms: jest.fn(),
  loadEnglishWords: jest.fn()
}));

describe('loadSearchWords', () => {
  beforeEach(() => {
    jest.mocked(loadWelshWordForms).mockReset();
    jest.mocked(loadEnglishWords).mockReset();
    process.exitCode = undefined;
  });

  afterAll(() => {
    process.exitCode = undefined;
  });

  it('loads both word lists', async () => {
    jest.mocked(loadWelshWordForms).mockResolvedValue({ loaded: true, rows: 10 });
    jest.mocked(loadEnglishWords).mockResolvedValue({ loaded: false, rows: 20 });

    await loadSearchWords();

    expect(loadWelshWordForms).toHaveBeenCalled();
    expect(loadEnglishWords).toHaveBeenCalled();
    expect(process.exitCode).toBeUndefined();
  });

  it('still loads the English words when loading the Welsh word forms fails, and exits with an error', async () => {
    jest.mocked(loadWelshWordForms).mockRejectedValue(new Error('Welsh load failed'));
    jest.mocked(loadEnglishWords).mockResolvedValue({ loaded: true, rows: 20 });

    await loadSearchWords();

    expect(loadEnglishWords).toHaveBeenCalled();
    expect(process.exitCode).toBe(1);
  });

  it('exits with an error when the database could not be reached', async () => {
    const unreachable = Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' });
    jest.mocked(loadWelshWordForms).mockRejectedValue(unreachable);
    jest.mocked(loadEnglishWords).mockResolvedValue({ loaded: true, rows: 20 });

    await loadSearchWords();

    expect(process.exitCode).toBe(1);
  });

  it('exits with an error when loading the English words fails', async () => {
    jest.mocked(loadWelshWordForms).mockResolvedValue({ loaded: true, rows: 10 });
    jest.mocked(loadEnglishWords).mockRejectedValue(new Error('English load failed'));

    await loadSearchWords();

    expect(process.exitCode).toBe(1);
  });
});
