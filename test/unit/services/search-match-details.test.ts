import { consumerDataSource } from '../../../src/db/consumer-source';
import { SearchResultDTO } from '../../../src/dtos/search-result-dto';
import { Locale } from '../../../src/enums/locale';
import { addMatchedWords, markedWords } from '../../../src/services/search-match-details';
import { logger } from '../../../src/utils/logger';

jest.mock('../../../src/db/consumer-source', () => ({ consumerDataSource: { query: jest.fn() } }));
jest.mock('../../../src/utils/logger', () => ({
  logger: { debug: jest.fn(), info: jest.fn(), warn: jest.fn(), error: jest.fn() }
}));

const result = (match_title: string, match_summary = ''): SearchResultDTO =>
  ({ id: 'ds-1', title: '', summary: '', match_title, match_summary }) as SearchResultDTO;

describe('markedWords', () => {
  it('gives the highlighted numbers as well as the words', () => {
    expect(markedWords(result('WIMD <mark>2019</mark> <mark>indicator</mark> data'))).toEqual(['2019', 'indicator']);
  });
});

describe('addMatchedWords', () => {
  beforeEach(() => {
    jest.mocked(consumerDataSource.query).mockReset();
  });

  it('ties a highlighted number to the number searched for', async () => {
    jest.mocked(consumerDataSource.query).mockResolvedValue([
      { word: '2019', stems: ['2019'] },
      { word: 'wimd', stems: ['wimd'] }
    ]);

    const [found] = await addMatchedWords(Locale.EnglishGb, 'wimd 2019', [result('WIMD <mark>2019</mark>')]);

    expect(found.matched_words).toEqual([{ word: '2019', searched: '2019' }]);
  });

  it('ties a mutated Welsh form to a searched base word that the word list does not give as a form of itself', async () => {
    // "cymreig" has no "cymreig -> cymreig" row in the word list, only its forms, such as "gymreig -> cymreig"
    jest.mocked(consumerDataSource.query).mockResolvedValue([{ form: 'gymreig', base: 'cymreig' }]);

    const [found] = await addMatchedWords(Locale.WelshGb, 'cymreig', [result('Data <mark>gymreig</mark>')]);

    expect(found.matched_words).toEqual([{ word: 'gymreig', searched: 'cymreig' }]);
  });

  it('gives each highlighted word as its own search word, and logs, when the word forms cannot be looked up', async () => {
    jest.mocked(consumerDataSource.query).mockRejectedValue(new Error('database unavailable'));

    const [found] = await addMatchedWords(Locale.EnglishGb, 'appointment', [
      result('Dental <mark>appointments</mark>')
    ]);

    expect(found.matched_words).toEqual([{ word: 'appointments', searched: 'appointments' }]);
    expect(logger.error).toHaveBeenCalled();
  });
});
