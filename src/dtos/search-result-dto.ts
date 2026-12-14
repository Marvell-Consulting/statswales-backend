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

// Smart search's results. When nothing matched the search, spelling correction found misspelt words and the
// corrected search found something, the results are for the corrected search: searched is what was searched for, and
// corrected gives each corrected word (lower case, without accents) and what it was corrected to. When search by
// meaning found something, confidence is match if any of the search's results, on any page, has its words, or related
// if all were found by meaning alone.
export interface SmartSearchResultsDTO {
  data: SearchResultDTO[];
  count: number;
  searched?: string;
  corrected?: Record<string, string>;
  confidence?: 'match' | 'related';
}
