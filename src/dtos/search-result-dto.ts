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
  // smart search with match details on: whether the result matches the search's words, has a filter value that does,
  // or was found by meaning alone. With the place rule on, a result for a search that names a place, such as
  // "unemployment in Cardiff", also matches its words when it has the rest of them and the place as a filter value,
  // which filter_matches gives
  found_by?: 'words' | 'filter' | 'meaning';
  // smart search with match details on: the highlighted words, each with the search word it is a form of
  matched_words?: MatchedWord[];
  // smart search with match details and filter values on, unless the search is in quotes: up to 2 of the result's
  // filter values that are the place the search names or have all the search's words, the place first
  filter_matches?: FilterMatch[];
  // smart search with match details and search by meaning on: for a result found by meaning alone, up to 2 words of
  // its title and summary closest in meaning to a search word, best first
  similar_words?: SimilarWord[];
}

// A word as it is in a result's text, and the search word, lower case and without accents, it is close in meaning to
export interface SimilarWord {
  word: string;
  similar_to: string;
}

// A filter value: the filter's name, its column in the data, and the value's reference and description
export interface FilterMatch {
  dimension: string;
  column: string;
  reference: string;
  value: string;
}

// A highlighted word, lower case, and the search word it is a form of, which may be the same word
export interface MatchedWord {
  word: string;
  searched: string;
}

// Smart search's results. When nothing matched the search, spelling correction found misspelt words and the
// corrected search found something, the results are for the corrected search: searched is what was searched for, and
// corrected gives each corrected word (lower case, without accents) and what it was corrected to. When search by
// meaning found something, confidence is match if any of the search's results, on any page, has its words or a filter
// value with them, or related if all were found by meaning alone. With match details on, match_count and related_count split count between the
// results that match the search's words or a filter value, and those found by meaning alone.
export interface SmartSearchResultsDTO {
  data: SearchResultDTO[];
  count: number;
  searched?: string;
  corrected?: Record<string, string>;
  confidence?: 'match' | 'related';
  match_count?: number;
  related_count?: number;
}
