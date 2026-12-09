import { config } from '../config';
import { SearchResultDTO } from '../dtos/search-result-dto';
import { Locale } from '../enums/locale';
import { ResultsetWithCount } from '../interfaces/resultset-with-count';
import { PublishedDatasetRepository } from '../repositories/published-dataset';

import { welshWordFormsQuery } from './welsh-word-forms';

// Smart search adds features to full-text search, each behind its own flag in config.search. With every
// flag off it returns exactly what fts returns, so the mode is safe to deploy before any feature is on.
export const SmartSearchService = {
  async search(
    locale: Locale,
    keywords: string,
    page?: number,
    limit?: number
  ): Promise<ResultsetWithCount<SearchResultDTO>> {
    // Welsh text is searched with every form of each word, so mutated and plural forms match. English text is
    // already searched with English stemming.
    if (config.search.wordForms && !locale.includes('en')) {
      const tsquery = await welshWordFormsQuery(keywords);
      return PublishedDatasetRepository.searchSimpleTsquery(locale, tsquery, page, limit);
    }

    return PublishedDatasetRepository.searchFTS(locale, keywords, false, page, limit);
  }
};
