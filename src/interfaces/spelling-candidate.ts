// A known word that a searched word could be a misspelling of, with what spelling correction needs to choose
export interface SpellingCandidate {
  // the searched word, lower case and without accents
  word: string;
  // the known word
  candidate: string;
  // trigram similarity of the 2 words, from 0 to 1
  similarity: number;
  // how many times the published datasets' titles and summaries use the known word, in either language
  frequency: number;
  // whether the known word is Welsh: a Welsh word form, or a word in the published Welsh titles and summaries
  welsh: boolean;
  // whether the known word is English: in the English word list, or in the published English titles and summaries
  english: boolean;
}
