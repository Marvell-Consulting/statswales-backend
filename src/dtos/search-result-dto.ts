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
  // smart search with match details on: whether the result matches the search's words or was found by meaning alone
  found_by?: 'words' | 'meaning';
  // smart search with match details on: the highlighted words, each with the search word it is a form of
  matched_words?: MatchedWord[];
}

// A highlighted word, lower case, and the search word it is a form of, which may be the same word
export interface MatchedWord {
  word: string;
  searched: string;
}

// Smart search's results. When nothing matched the search, spelling correction found misspelt words and the
// corrected search found something, the results are for the corrected search: searched is what was searched for, and
// corrected gives each corrected word (lower case, without accents) and what it was corrected to. When search by
// meaning found something, confidence is match if any of the search's results, on any page, has its words, or related
// if all were found by meaning alone. With match details on, match_count and related_count split count between the
// results that match the search's words and those found by meaning alone.
export interface SmartSearchResultsDTO {
  data: SearchResultDTO[];
  count: number;
  searched?: string;
  corrected?: Record<string, string>;
  confidence?: 'match' | 'related';
  match_count?: number;
  related_count?: number;
}
