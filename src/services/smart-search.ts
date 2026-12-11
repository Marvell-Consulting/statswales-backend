import { config } from '../config';
import { SearchResultDTO, SmartSearchResultsDTO } from '../dtos/search-result-dto';
import { Locale } from '../enums/locale';
import { ResultsetWithCount } from '../interfaces/resultset-with-count';
import { PublishedDatasetRepository } from '../repositories/published-dataset';
import { logger } from '../utils/logger';

import { Correction, correctSpelling } from './spelling';
import { welshWordFormsQuery } from './welsh-word-forms';

// Keyword search of the published titles and summaries in the site's language
const keywordSearch = async (
  locale: Locale,
  keywords: string,
  page?: number,
  limit?: number
): Promise<ResultsetWithCount<SearchResultDTO>> => {
  // Welsh text is searched with every form of each word, so mutated and plural forms match. English text is
  // already searched with English stemming.
  if (config.search.wordForms && !locale.includes('en')) {
    const tsquery = await welshWordFormsQuery(keywords);
    return PublishedDatasetRepository.searchSimpleTsquery(locale, tsquery, page, limit);
  }

  return PublishedDatasetRepository.searchFTS(locale, keywords, false, page, limit);
};

// Smart search adds features to full-text search, each behind its own flag in config.search. With every
// flag off it returns exactly what fts returns, so the mode is safe to deploy before any feature is on.
export const SmartSearchService = {
  async search(locale: Locale, keywords: string, page?: number, limit?: number): Promise<SmartSearchResultsDTO> {
    const results = await keywordSearch(locale, keywords, page, limit);
    if (!config.search.spelling || results.count > 0) return results;

    // nothing matched, so search again with any misspelt words corrected. Correction is an extra, so if looking for
    // a correction or the corrected search fails, the search as typed still gets its results. A correction that also
    // finds nothing isn't reported, as saying what was searched for instead would only point to another empty search.
    let correction: Correction | undefined;
    try {
      correction = await correctSpelling(locale, keywords);
    } catch (err) {
      logger.error(err, 'smart search: spelling correction failed, returning the results for the search as typed');
      return results;
    }
    if (!correction) return results;

    try {
      const corrected = await keywordSearch(locale, correction.searched, page, limit);
      if (corrected.count === 0) return results;
      return { ...corrected, searched: correction.searched, corrected: correction.corrected };
    } catch (err) {
      logger.error(err, 'smart search: corrected search failed, returning the results for the search as typed');
      return results;
    }
  }
};
