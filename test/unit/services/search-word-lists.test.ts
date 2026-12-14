import { config } from '../../../src/config';
import { loadWordListsOnStart } from '../../../src/services/search-word-lists';
import { loadEnglishWords, loadWelshWordForms } from '../../../src/services/search-words';

jest.mock('../../../src/utils/logger', () => ({
  logger: { debug: jest.fn(), info: jest.fn(), warn: jest.fn(), error: jest.fn() }
}));

jest.mock('../../../src/config', () => ({
  config: { search: { wordForms: false, bothLanguages: false, spelling: false } }
}));

jest.mock('../../../src/services/search-words', () => ({
  loadWelshWordForms: jest.fn(),
  loadEnglishWords: jest.fn()
}));

describe('loadWordListsOnStart', () => {
  beforeEach(() => {
    config.search.wordForms = false;
    config.search.spelling = false;
    jest.mocked(loadWelshWordForms).mockReset().mockResolvedValue({ loaded: true, rows: 10 });
    jest.mocked(loadEnglishWords).mockReset().mockResolvedValue({ loaded: true, rows: 20 });
  });

  it('loads nothing when word forms and spelling are both off', async () => {
    await loadWordListsOnStart();

    expect(loadWelshWordForms).not.toHaveBeenCalled();
    expect(loadEnglishWords).not.toHaveBeenCalled();
  });

  it.each(['wordForms', 'spelling'] as const)('loads both word lists when %s is on', async (flag) => {
    config.search[flag] = true;

    await loadWordListsOnStart();

    expect(loadWelshWordForms).toHaveBeenCalled();
    expect(loadEnglishWords).toHaveBeenCalled();
  });

  it('still loads the English words when loading the Welsh word forms fails, and does not stop start-up', async () => {
    config.search.spelling = true;
    jest.mocked(loadWelshWordForms).mockRejectedValue(new Error('Welsh load failed'));

    await expect(loadWordListsOnStart()).resolves.toBeUndefined();
    expect(loadEnglishWords).toHaveBeenCalled();
  });

  it('does not stop start-up when loading the English words fails', async () => {
    config.search.spelling = true;
    jest.mocked(loadEnglishWords).mockRejectedValue(new Error('English load failed'));

    await expect(loadWordListsOnStart()).resolves.toBeUndefined();
  });

  it('tries the load again when the database could not be reached', async () => {
    config.search.spelling = true;
    const unreachable = Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' });
    jest.mocked(loadWelshWordForms).mockRejectedValueOnce(unreachable);
    const sleep = jest.fn().mockResolvedValue(undefined);

    await loadWordListsOnStart({ sleep });

    expect(sleep).toHaveBeenCalledTimes(1);
    expect(loadWelshWordForms).toHaveBeenCalledTimes(2);
    expect(loadEnglishWords).toHaveBeenCalledTimes(1);
  });
});
