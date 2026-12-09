import { SearchResultDTO } from '../dtos/search-result-dto';
import { Locale } from '../enums/locale';
import { ResultsetWithCount } from '../interfaces/resultset-with-count';
import { PublishedDatasetRepository } from '../repositories/published-dataset';

// Smart search adds features to full-text search, each behind its own flag in config.search. With every
// flag off it returns exactly what fts returns, so the mode is safe to deploy before any feature is on.
// No feature is built yet, so for now it always returns the fts results.
export const SmartSearchService = {
  async search(
    locale: Locale,
    keywords: string,
    page?: number,
    limit?: number
  ): Promise<ResultsetWithCount<SearchResultDTO>> {
    return PublishedDatasetRepository.searchFTS(locale, keywords, false, page, limit);
  }
};
