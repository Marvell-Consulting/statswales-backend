export interface SearchResultDTO {
  id: string;
  title: string;
  summary?: string;
  match?: string;
  match_title?: string;
  match_summary?: string;
  rank?: string;
  first_published_at?: string;
  unpublished_at?: string;
  last_updated_at?: string;
  archived_at?: string;
}

// Smart search's results. When nothing matched the search and spelling correction found misspelt words, the
// results are for the corrected search: searched is what was searched for, and corrected gives each corrected word
// (lower case, without accents) and what it was corrected to.
export interface SmartSearchResultsDTO {
  data: SearchResultDTO[];
  count: number;
  searched?: string;
  corrected?: Record<string, string>;
}
