import { consumerDataSource } from '../db/consumer-source';
import { MatchedWord, SearchResultDTO } from '../dtos/search-result-dto';
import { Locale } from '../enums/locale';
import { logger } from '../utils/logger';

// What smart search says about how each result was found, when match details are on: whether it matches the search's
// words, and which of its words are highlighted, each with the search word it is a form of.

const MARKED = /<mark>(.*?)<\/mark>/g;
// A word: a run of letters, the accents on them and numbers, as a year can be searched for
const WORD = /[\p{L}\p{M}\p{N}]+/gu;

// Lower case, without accents, as the Welsh word forms are stored
const plain = (text: string): string => text.normalize('NFKD').replace(/\p{M}/gu, '').toLowerCase();

const wordsIn = (text: string): string[] => (text.match(WORD) ?? []).map((word) => word.toLowerCase());

// The result's highlighted words, lower case, once each, in the order they first appear in its title then summary
export const markedWords = (result: SearchResultDTO): string[] => {
  const text = `${result.match_title ?? ''} ${result.match_summary ?? ''}`;
  return [...new Set([...text.matchAll(MARKED)].flatMap((match) => wordsIn(match[1])))];
};

// For each word, the keys it shares with its other forms: its English stems, or the Welsh base words it is a form of.
// Every word is also its own key.
const formKeys = async (locale: Locale, words: string[]): Promise<Map<string, Set<string>>> => {
  const keys = new Map(words.map((word) => [word, new Set([plain(word)])]));
  if (locale.includes('en')) {
    const rows = (await consumerDataSource.query(
      `SELECT w AS word, ts_lexize('english_stem', w) AS stems FROM unnest($1::text[]) AS w`,
      [words]
    )) as { word: string; stems: string[] | null }[];
    for (const { word, stems } of rows) for (const stem of stems ?? []) keys.get(word)?.add(`stem:${stem}`);
  } else {
    const rows = (await consumerDataSource.query(`SELECT form, base FROM search_word_form WHERE form = ANY($1)`, [
      [...new Set(words.map(plain))]
    ])) as { form: string; base: string }[];
    for (const word of words) {
      // A word is a base word of itself: the word list gives a few base words, such as "cymreig", only as the base of
      // their other forms, so without this a search for one would not tie to them
      keys.get(word)?.add(`base:${plain(word)}`);
      for (const row of rows) if (row.form === plain(word)) keys.get(word)?.add(`base:${row.base}`);
    }
  }
  return keys;
};

const sharesKey = (a: Set<string> | undefined, b: Set<string> | undefined): boolean =>
  [...(a ?? [])].some((key) => b?.has(key));

// Gives each result its highlighted words, each with the search word it is a form of. A highlighted word that can't be
// tied to a search word is given as its own search word.
export const addMatchedWords = async (
  locale: Locale,
  keywords: string,
  results: SearchResultDTO[]
): Promise<SearchResultDTO[]> => {
  const marked = results.map(markedWords);
  const highlighted = [...new Set(marked.flat())];
  if (highlighted.length === 0) return results.map((result) => ({ ...result, matched_words: [] }));

  const searchWords = [...new Set(wordsIn(keywords))];
  // match details are an extra, so if the word forms can't be looked up, each word is given as its own search word
  // rather than failing the search
  const keys = await formKeys(locale, [...new Set([...highlighted, ...searchWords])]).catch((err) => {
    logger.error(err, 'smart search: could not look up the forms of the highlighted words');
    return new Map<string, Set<string>>();
  });
  const searchedFor = (word: string): string =>
    searchWords.find((s) => plain(s) === plain(word)) ??
    searchWords.find((s) => sharesKey(keys.get(s), keys.get(word))) ??
    word;

  return results.map((result, i) => ({
    ...result,
    matched_words: marked[i].map((word): MatchedWord => ({ word, searched: searchedFor(word) }))
  }));
};
