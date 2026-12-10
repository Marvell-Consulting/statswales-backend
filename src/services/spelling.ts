import { Locale } from '../enums/locale';
import type { SpellingCandidate } from '../interfaces/spelling-candidate';
import { PublishedDatasetRepository } from '../repositories/published-dataset';

export type { SpellingCandidate } from '../interfaces/spelling-candidate';

// Spelling correction for smart search, used only when a search finds nothing. A searched word is corrected only if
// it isn't a known word in either language, and only to a known word close to it:
// - up to 2 letters out for words of 5 letters or more, where swapping 2 neighbouring letters counts as 1
// - for shorter words, only a swap of 2 neighbouring letters, as short words have too many near neighbours ("copd"
//   and "cod")
// - a word 2 letters out only to a word the published datasets use, as the word lists hold many rare words 2 letters
//   from a real search word
// The closest word wins, then a word in the site's language, then the word the published datasets use most.

// Words of 1 or 2 letters are never corrected: almost every swap of one is another real word or abbreviation in
// one of the 2 languages, as in the prototype
const MIN_WORD_LENGTH = 3;
// Longer words are left as typed: the longest word in either list is 26 letters, and each letter of a word adds a
// swapped copy of it to the query
const MAX_WORD_LENGTH = 30;
// Searches with more words to check than this are not corrected, as each word adds 30 to 40 ms to the query
const MAX_WORDS_TO_CHECK = 6;
const SHORT_WORD_LENGTH = 4;
const MAX_DISTANCE = 2;

export interface Correction {
  // the search as it was run, with each corrected word swapped in
  searched: string;
  // each corrected word, lower case and without accents, and what it was corrected to
  corrected: Record<string, string>;
}

// Lower case, without accents, as the search text and word lists are stored
const plain = (text: string): string => text.normalize('NFKD').replace(/\p{M}/gu, '').toLowerCase();

// A word of the search, as typed: a run of letters and the accents on them
const WORD = /[\p{L}\p{M}]+/gu;
// Only words made of the letters a to z once accents are off are checked, as only those are in the word lists
const PLAIN_WORD = /^[a-z]+$/;

// The searched words worth checking, once each, split as applyCorrections splits them
export const wordsToCheck = (keywords: string): string[] => [
  ...new Set(
    (keywords.match(WORD) ?? [])
      .map(plain)
      .filter((word) => PLAIN_WORD.test(word) && word.length >= MIN_WORD_LENGTH && word.length <= MAX_WORD_LENGTH)
  )
];

// The word with each pair of neighbouring letters swapped, leaving out any that are the word itself
export const neighbourSwaps = (word: string): string[] => {
  const swaps = new Set<string>();
  for (let i = 0; i < word.length - 1; i++) {
    const swapped = word.slice(0, i) + word[i + 1] + word[i] + word.slice(i + 2);
    if (swapped !== word) swaps.add(swapped);
  }
  return [...swaps];
};

// The fewest letters added, removed or changed to turn one word into the other, where swapping 2 neighbouring
// letters counts as 1 change (optimal string alignment distance)
export const editDistance = (a: string, b: string): number => {
  const d = Array.from({ length: a.length + 1 }, (_row, i) =>
    Array.from({ length: b.length + 1 }, (_column, j) => (i === 0 ? j : j === 0 ? i : 0))
  );
  for (let i = 1; i <= a.length; i++) {
    for (let j = 1; j <= b.length; j++) {
      const cost = a[i - 1] === b[j - 1] ? 0 : 1;
      d[i][j] = Math.min(d[i - 1][j] + 1, d[i][j - 1] + 1, d[i - 1][j - 1] + cost);
      if (i > 1 && j > 1 && a[i - 1] === b[j - 2] && a[i - 2] === b[j - 1]) {
        d[i][j] = Math.min(d[i][j], d[i - 2][j - 2] + 1);
      }
    }
  }
  return d[a.length][b.length];
};

export const isNeighbourSwap = (a: string, b: string): boolean => a !== b && neighbourSwaps(a).includes(b);

// Compares sort keys item by item
const compareKeys = (a: (number | string)[], b: (number | string)[]): number => {
  for (let i = 0; i < a.length; i++) {
    if (a[i] < b[i]) return -1;
    if (a[i] > b[i]) return 1;
  }
  return 0;
};

// The best correction for each searched word that has one
export const chooseCorrections = (candidates: SpellingCandidate[], siteLanguage: 'en' | 'cy'): Map<string, string> => {
  const best = new Map<string, { candidate: string; key: [number, number, number, number, string] }>();

  for (const row of candidates) {
    const distance = editDistance(row.word, row.candidate);
    const closeEnough =
      row.word.length <= SHORT_WORD_LENGTH ? isNeighbourSwap(row.word, row.candidate) : distance <= MAX_DISTANCE;
    if (!closeEnough || distance === 0) continue;
    if (distance === MAX_DISTANCE && row.frequency === 0) continue;

    const inSiteLanguage = siteLanguage === 'cy' ? row.welsh : row.english;
    // lower is better: closest, then in the site's language, then most used, then most similar, then by spelling so
    // the choice doesn't depend on the order the candidates came in
    const key: [number, number, number, number, string] = [
      distance,
      inSiteLanguage ? 0 : 1,
      -row.frequency,
      -row.similarity,
      row.candidate
    ];

    const current = best.get(row.word);
    if (!current || compareKeys(key, current.key) < 0) best.set(row.word, { candidate: row.candidate, key });
  }

  return new Map([...best].map(([word, { candidate }]) => [word, candidate]));
};

// The search with each corrected word swapped in, keeping everything else as typed
export const applyCorrections = (keywords: string, corrections: Map<string, string>): string =>
  keywords.replace(WORD, (token) => corrections.get(plain(token)) ?? token);

// The search with its misspelt words corrected, or undefined if it has none that can be corrected
export const correctSpelling = async (locale: Locale, keywords: string): Promise<Correction | undefined> => {
  const words = wordsToCheck(keywords);
  if (words.length > MAX_WORDS_TO_CHECK) return undefined;

  const swaps = words.flatMap((word) => neighbourSwaps(word).map((swapped) => ({ word, swapped })));
  const candidates = await PublishedDatasetRepository.spellingCandidates(locale, words, swaps);

  const corrections = chooseCorrections(candidates, locale.includes('en') ? 'en' : 'cy');
  if (corrections.size === 0) return undefined;

  return { searched: applyCorrections(keywords, corrections), corrected: Object.fromEntries(corrections) };
};
