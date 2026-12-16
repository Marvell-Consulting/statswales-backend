import { config } from '../config';
import { SearchResultDTO, SmartSearchResultsDTO } from '../dtos/search-result-dto';
import { Locale } from '../enums/locale';
import { ResultsetWithCount } from '../interfaces/resultset-with-count';
import { PublishedDatasetRepository } from '../repositories/published-dataset';
import { logger } from '../utils/logger';

import { modelServiceConfigured } from './model-service';
import { addMatchedWords } from './search-match-details';
import { searchByMeaning } from './search-meaning';
import { Correction, correctSpelling } from './spelling';
import { welshWordFormsQuery } from './welsh-word-forms';

// Keyword search of the published titles and summaries in the site's language: a page of results, every matching
// dataset's id in order, or the results for given datasets
interface KeywordSearch {
  page(page?: number, limit?: number): Promise<ResultsetWithCount<SearchResultDTO>>;
  rank(): Promise<string[]>;
  results(ids: string[]): Promise<SearchResultDTO[]>;
}

const keywordSearch = async (locale: Locale, keywords: string): Promise<KeywordSearch> => {
  // Welsh text is searched with every form of each word, so mutated and plural forms match. English text is
  // already searched with English stemming.
  if (config.search.wordForms && !locale.includes('en')) {
    const tsquery = await welshWordFormsQuery(keywords);
    return {
      page: (page, limit) => PublishedDatasetRepository.searchSimpleTsquery(locale, tsquery, page, limit),
      rank: () => PublishedDatasetRepository.rankSimpleTsquery(locale, tsquery),
      results: (ids) => PublishedDatasetRepository.searchResultsSimpleTsquery(locale, tsquery, ids)
    };
  }

  return {
    page: (page, limit) => PublishedDatasetRepository.searchFTS(locale, keywords, false, page, limit),
    rank: () => PublishedDatasetRepository.rankFTS(locale, keywords),
    results: (ids) => PublishedDatasetRepository.searchResultsFTS(locale, keywords, ids)
  };
};

// When nothing matched, the search with any misspelt words corrected, if that finds something. Correction is an extra,
// so if looking for a correction or the corrected search fails, it is logged and the search as typed is kept.
const correctedSearch = async <T>(
  locale: Locale,
  keywords: string,
  run: (search: KeywordSearch) => Promise<T>,
  found: (result: T) => boolean
): Promise<{ correction: Correction; search: KeywordSearch; result: T } | undefined> => {
  let correction: Correction | undefined;
  try {
    correction = await correctSpelling(locale, keywords);
  } catch (err) {
    logger.error(err, 'smart search: spelling correction failed, returning the results for the search as typed');
    return undefined;
  }
  if (!correction) return undefined;

  try {
    const search = await keywordSearch(locale, correction.searched);
    const result = await run(search);
    // a correction that also finds nothing isn't reported, as saying what was searched for instead would only point
    // to another empty search
    return found(result) ? { correction, search, result } : undefined;
  } catch (err) {
    logger.error(err, 'smart search: corrected search failed, returning the results for the search as typed');
    return undefined;
  }
};

const spellingFields = (correction?: Correction): Pick<SmartSearchResultsDTO, 'searched' | 'corrected'> =>
  correction ? { searched: correction.searched, corrected: correction.corrected } : {};

// With match details on, says how each result was found and splits the count. matching holds the ids of the results
// that match the search's words, or is undefined when they all do. relatedCount is how many of count were found by
// meaning alone. keywords is the search as it was run, after any spelling correction.
const withMatchDetails = async (
  locale: Locale,
  keywords: string,
  results: SmartSearchResultsDTO,
  matching?: Set<string>,
  relatedCount = 0
): Promise<SmartSearchResultsDTO> => {
  if (!config.search.matchDetails) return results;
  const found = results.data.map(
    (result): SearchResultDTO => ({ ...result, found_by: !matching || matching.has(result.id) ? 'words' : 'meaning' })
  );
  return {
    ...results,
    data: await addMatchedWords(locale, keywords, found),
    match_count: results.count - relatedCount,
    related_count: relatedCount
  };
};

// Search by meaning is an extra, so if it fails, it is logged and the search returns the keyword results alone
const findByMeaning = (locale: Locale, text: string): Promise<string[] | undefined> =>
  searchByMeaning(locale, text).catch((err) => {
    logger.error(err, 'smart search: search by meaning failed, returning the keyword results alone');
    return undefined;
  });

const searchByKeywords = async (
  locale: Locale,
  keywords: string,
  page?: number,
  limit?: number
): Promise<SmartSearchResultsDTO> => {
  const search = await keywordSearch(locale, keywords);
  const results = await search.page(page, limit);
  if (!config.search.spelling || results.count > 0) return withMatchDetails(locale, keywords, results);

  const corrected = await correctedSearch(
    locale,
    keywords,
    (s) => s.page(page, limit),
    (r) => r.count > 0
  );
  if (!corrected) return withMatchDetails(locale, keywords, results);
  const { correction, result } = corrected;
  return withMatchDetails(locale, correction.searched, { ...result, ...spellingFields(correction) });
};

// The keyword results, then the other datasets found by meaning, up to the related limit. Every dataset keyword search
// finds is ranked, so a page can be chosen from the joined list, and only that page's results are fetched.
const searchWithMeaning = async (
  locale: Locale,
  keywords: string,
  page?: number,
  limit?: number
): Promise<SmartSearchResultsDTO> => {
  let byMeaning = findByMeaning(locale, keywords);
  let search = await keywordSearch(locale, keywords);
  let ranked = await search.rank();
  let correction: Correction | undefined;

  if (config.search.spelling && ranked.length === 0) {
    const corrected = await correctedSearch(
      locale,
      keywords,
      (s) => s.rank(),
      (r) => r.length > 0
    );
    if (corrected) {
      ({ correction, search, result: ranked } = corrected);
      byMeaning = findByMeaning(locale, correction.searched);
    }
  }

  const searched = correction?.searched ?? keywords;

  // if search by meaning failed or found nothing, the results are the keyword results alone
  const meaningIds = await byMeaning;
  if (!meaningIds?.length) {
    return withMatchDetails(locale, searched, { ...(await search.page(page, limit)), ...spellingFields(correction) });
  }

  const matching = new Set(ranked);
  const related = meaningIds.filter((id) => !matching.has(id)).slice(0, config.search.relatedLimit);
  const joined = [...ranked, ...related];
  const start = page && limit ? (page - 1) * limit : 0;
  const ids = limit ? joined.slice(start, start + limit) : joined.slice(start);
  const results: SmartSearchResultsDTO = {
    data: await search.results(ids),
    count: joined.length,
    ...spellingFields(correction),
    confidence: ranked.length > 0 ? 'match' : 'related'
  };
  return withMatchDetails(locale, searched, results, matching, related.length);
};

// Smart search adds features to full-text search, each behind its own flag in config.search. With every
// flag off it returns what fts returns, so the mode is safe to deploy before any feature is on. The one difference is
// that curly double quotes keep a phrase, as straight ones do.
// A search with words in double quotes asks for the words as typed, so it is a keyword search alone, with no spelling
// correction and nothing found by meaning. A lone double quote, such as one for inches, or quotes with no letters or
// numbers between them don't count.
export const SmartSearchService = {
  async search(locale: Locale, typed: string, page?: number, limit?: number): Promise<SmartSearchResultsDTO> {
    const keywords = typed.replace(/[“”]/g, '"');
    if (/"[^"]*[\p{L}\p{N}][^"]*"/u.test(keywords)) {
      return withMatchDetails(locale, keywords, await (await keywordSearch(locale, keywords)).page(page, limit));
    }
    if (modelServiceConfigured()) return searchWithMeaning(locale, keywords, page, limit);
    return searchByKeywords(locale, keywords, page, limit);
  }
};
