import { config } from '../config';
import { FilterMatch, SearchResultDTO, SmartSearchResultsDTO } from '../dtos/search-result-dto';
import { Locale } from '../enums/locale';
import { ResultsetWithCount } from '../interfaces/resultset-with-count';
import { FilterValueMatch, PublishedDatasetRepository } from '../repositories/published-dataset';
import { logger } from '../utils/logger';

import { modelServiceConfigured } from './model-service';
import { DimensionMatches, findDimensionMatches } from './search-dimensions';
import { addMatchedWords } from './search-match-details';
import { searchByMeaning } from './search-meaning';
import { findPlace } from './search-places';
import { addSimilarWords } from './search-word-vectors';
import { Correction, correctSpelling } from './spelling';
import { welshWordFormsQuery } from './welsh-word-forms';

// Keyword search of the published titles and summaries in the site's language: a page of results, every matching
// dataset's id in order, the results for given datasets, or the filter values that have the search's words
export interface KeywordSearch {
  page(page?: number, limit?: number): Promise<ResultsetWithCount<SearchResultDTO>>;
  rank(): Promise<string[]>;
  results(ids: string[]): Promise<SearchResultDTO[]>;
  filterValues(): Promise<FilterValueMatch[]>;
}

export const keywordSearch = async (locale: Locale, keywords: string): Promise<KeywordSearch> => {
  // Welsh text is searched with every form of each word, so mutated and plural forms match. English text is
  // already searched with English stemming.
  if (config.search.wordForms && !locale.includes('en')) {
    const tsquery = await welshWordFormsQuery(keywords);
    return {
      page: (page, limit) => PublishedDatasetRepository.searchSimpleTsquery(locale, tsquery, page, limit),
      rank: () => PublishedDatasetRepository.rankSimpleTsquery(locale, tsquery),
      results: (ids) => PublishedDatasetRepository.searchResultsSimpleTsquery(locale, tsquery, ids),
      filterValues: () => PublishedDatasetRepository.filterValueMatchesSimpleTsquery(locale, tsquery)
    };
  }

  return {
    page: (page, limit) => PublishedDatasetRepository.searchFTS(locale, keywords, false, page, limit),
    rank: () => PublishedDatasetRepository.rankFTS(locale, keywords),
    results: (ids) => PublishedDatasetRepository.searchResultsFTS(locale, keywords, ids),
    filterValues: () => PublishedDatasetRepository.filterValueMatchesFTS(locale, keywords)
  };
};

// What a search matched: the datasets with its words, in order, then the other datasets with the rest of its words
// and the place it names as a filter value, then the other datasets matched by several whole filter values, then the
// other datasets with a filter value that has its words, in order of their best value. Each dataset's filter values
// are every whole value it matched, then the others, the place's first, until it has 2.
interface Matches {
  words: string[];
  places: string[];
  dimensions: string[];
  filters: string[];
  filterValues: Map<string, FilterMatch[]>;
}

const FILTER_MATCHES_PER_DATASET = 2;

const noPlaceMatches = { ids: [] as string[], values: [] as FilterValueMatch[] };

// With the place rule on, the datasets without all the search's words that have the rest of them and the place it
// names as a whole filter value, in the order the rest ranks them, and the place's values for these datasets and for
// those that have all the words. A place alone, such as "Powys", is left to the search as it is. The place rule is an
// extra, so if it fails, it is logged and the search returns its other matches.
const findPlaceMatches = async (
  locale: Locale,
  keywords: string,
  words: Set<string>
): Promise<{ ids: string[]; values: FilterValueMatch[] }> => {
  if (!config.search.places) return noPlaceMatches;
  const found = findPlace(keywords);
  if (!found) return noPlaceMatches;

  try {
    const values = await PublishedDatasetRepository.placeValueMatches(locale, found.place.names);
    if (values.length === 0) return noPlaceMatches;
    const withPlace = new Set(values.map((value) => value.id));
    const rest = await (await keywordSearch(locale, found.rest)).rank();
    const ids = rest.filter((id) => withPlace.has(id) && !words.has(id));
    const shown = new Set([...words, ...ids]);
    return { ids, values: values.filter((value) => shown.has(value.id)) };
  } catch (err) {
    logger.error(err, 'smart search: place matching failed, returning the other matches');
    return noPlaceMatches;
  }
};

const noDimensionMatches: DimensionMatches = { ids: [], parts: new Map() };

// With dimension search on, the datasets not in shown that match the search by several whole filter values, and the
// values matched by these and by those in shown. Like the place rule, it is an extra, so if it fails, it is logged and
// the search returns its other matches.
const findDimensionMatchesOrNone = async (
  locale: Locale,
  keywords: string,
  shown: Set<string>
): Promise<DimensionMatches> => {
  if (!config.search.dimensions) return noDimensionMatches;
  try {
    const rank = (text: string): Promise<string[]> => keywordSearch(locale, text).then((search) => search.rank());
    return await findDimensionMatches(locale, keywords, rank, shown);
  } catch (err) {
    logger.error(err, 'smart search: dimension matching failed, returning the other matches');
    return noDimensionMatches;
  }
};

const findMatches =
  (locale: Locale) =>
  async (search: KeywordSearch, keywords: string): Promise<Matches> => {
    const words = await search.rank();
    if (!config.search.filterValues) {
      return { words, places: [], dimensions: [], filters: [], filterValues: new Map() };
    }

    const withWords = new Set(words);
    const places = await findPlaceMatches(locale, keywords, withWords);
    const shown = new Set([...words, ...places.ids]);
    // independent of each other, so run together to keep the search quick
    const [filterMatches, found] = await Promise.all([
      search.filterValues(),
      findDimensionMatchesOrNone(locale, keywords, shown)
    ]);
    const filters = [...new Set(filterMatches.map((match) => match.id))].filter((id) => !shown.has(id));
    // a dataset already found by one filter value keeps its place among those matches, so no match moves
    const withFilter = new Set(filters);
    const dimensions = found.ids.filter((id) => !withFilter.has(id));

    // A dataset's whole values first, then its other values while it has fewer than FILTER_MATCHES_PER_DATASET. Whole
    // values come for datasets that didn't match as well, so only those found by words, place or whole values get them.
    const filterValues = new Map<string, FilterMatch[]>();
    for (const id of [...shown, ...dimensions]) {
      const parts = found.parts.get(id);
      if (parts) filterValues.set(id, [...parts]);
    }
    for (const { id, dimension, column, reference, value } of [...places.values, ...filterMatches]) {
      const values = filterValues.get(id) ?? [];
      const known = values.some((v) => v.column === column && v.reference === reference);
      if (!known && values.length < FILTER_MATCHES_PER_DATASET) values.push({ dimension, column, reference, value });
      filterValues.set(id, values);
    }
    return { words, places: places.ids, dimensions, filters, filterValues };
  };

// Dimension matches count, so a search matched only by its parts isn't spelling corrected: every word in it was
// found as a filter value, a place, a year or in the datasets' words
const matched = (m: Matches): number => m.words.length + m.places.length + m.dimensions.length + m.filters.length;

// When nothing matched, the search with any misspelt words corrected, if that finds something. Correction is an extra,
// so if looking for a correction or the corrected search fails, it is logged and the search as typed is kept.
const correctedSearch = async <T>(
  locale: Locale,
  keywords: string,
  run: (search: KeywordSearch, searched: string) => Promise<T>,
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
    const result = await run(search, correction.searched);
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

// With match details on, says how each result was found and splits the count. matches says which results match the
// search's words or a filter value, or is undefined when they all match its words and filter values weren't searched,
// as for a search in quotes. relatedCount is how many of count
// were found by meaning alone. keywords is the search as it was run, after any spelling correction.
const withMatchDetails = async (
  locale: Locale,
  keywords: string,
  results: SmartSearchResultsDTO,
  matches?: Matches,
  relatedCount = 0
): Promise<SmartSearchResultsDTO> => {
  if (!config.search.matchDetails) return results;
  const words = new Set([...(matches?.words ?? []), ...(matches?.places ?? [])]);
  const filters = new Set([...(matches?.dimensions ?? []), ...(matches?.filters ?? [])]);
  const foundBy = (id: string): SearchResultDTO['found_by'] => {
    if (!matches || words.has(id)) return 'words';
    return filters.has(id) ? 'filter' : 'meaning';
  };
  const found = results.data.map(
    (result): SearchResultDTO => ({
      ...result,
      found_by: foundBy(result.id),
      ...(config.search.filterValues && matches ? { filter_matches: matches.filterValues.get(result.id) ?? [] } : {})
    })
  );
  return {
    ...results,
    data: await addMatchedWords(locale, keywords, found),
    match_count: results.count - relatedCount,
    related_count: relatedCount
  };
};

// Search by meaning is an extra, so if it fails, it is logged and the search returns the keyword results alone
const findByMeaning = (locale: Locale, text: string): Promise<{ model: string; ids: string[] } | undefined> =>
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

// The keyword results, then the datasets matched by place, then by several whole filter values, then by a filter value
// that has the search's words, then, with search by meaning on, the other datasets found by meaning, up to the related
// limit. Every match is ranked, so a page can be chosen from the joined list, and only that page's results are fetched.
const searchRanked = async (
  locale: Locale,
  keywords: string,
  withMeaning: boolean,
  page?: number,
  limit?: number
): Promise<SmartSearchResultsDTO> => {
  let byMeaning = withMeaning ? findByMeaning(locale, keywords) : undefined;
  let search = await keywordSearch(locale, keywords);
  let matches = await findMatches(locale)(search, keywords);
  let correction: Correction | undefined;

  if (config.search.spelling && matched(matches) === 0) {
    const corrected = await correctedSearch(locale, keywords, findMatches(locale), (m) => matched(m) > 0);
    if (corrected) {
      ({ correction, search, result: matches } = corrected);
      if (withMeaning) byMeaning = findByMeaning(locale, correction.searched);
    }
  }

  const searched = correction?.searched ?? keywords;
  const meaning = await byMeaning;
  const meaningIds = meaning?.ids;

  // if search by meaning is off, failed or found nothing, and filter values are off, the results are the keyword
  // results alone, as fts gives them
  if (!meaningIds?.length && !config.search.filterValues) {
    return withMatchDetails(locale, searched, { ...(await search.page(page, limit)), ...spellingFields(correction) });
  }

  const matching = [...matches.words, ...matches.places, ...matches.dimensions, ...matches.filters];
  const matchingIds = new Set(matching);
  const related = (meaningIds ?? []).filter((id) => !matchingIds.has(id)).slice(0, config.search.relatedLimit);
  const joined = [...matching, ...related];
  const start = page && limit ? (page - 1) * limit : 0;
  const ids = limit ? joined.slice(start, start + limit) : joined.slice(start);
  const results: SmartSearchResultsDTO = {
    data: await search.results(ids),
    count: joined.length,
    ...spellingFields(correction),
    ...(meaningIds?.length ? { confidence: matching.length > 0 ? 'match' : 'related' } : {})
  };
  const detailed = await withMatchDetails(locale, searched, results, matches, related.length);
  if (!meaning || !config.search.matchDetails) return detailed;
  return { ...detailed, data: await addSimilarWords(locale, meaning.model, searched, detailed.data) };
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
    if (modelServiceConfigured()) return searchRanked(locale, keywords, true, page, limit);
    if (config.search.filterValues) return searchRanked(locale, keywords, false, page, limit);
    return searchByKeywords(locale, keywords, page, limit);
  }
};
