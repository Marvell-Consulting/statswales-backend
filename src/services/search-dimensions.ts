import { FilterMatch } from '../dtos/search-result-dto';

import { findPlaces, LEFT_OUT, placeText, QUOTED, radicalForms, SMALL_WORDS, wordsOf } from './search-places';
import { findYears } from './search-years';

// The parts of a search that can match a whole filter value, a place or a year (SW-1374): "asthma Cardiff and Vale
// 2024" can be "asthma", "Cardiff and Vale" and 2024, each a whole value of a different filter.

// Word indexes into wordsOf(keywords), end exclusive
export interface Span {
  start: number;
  end: number;
}

export interface SearchPhrases {
  // each candidate run of words, as placeText gives it, with where it is
  values: Map<string, Span[]>;
  // each name of each place in the search, as placeText gives it, with where the place is
  places: Map<string, Span[]>;
  years: { year: number; span: Span }[];
}

// The longest run of words that can be one filter value
export const MAX_RUN_WORDS = 6;

export type PartKind = 'value' | 'place' | 'year';

export interface Part extends Span, FilterMatch {
  kind: PartKind;
}

const add = (map: Map<string, Span[]>, text: string, span: Span): void => {
  const spans = map.get(text) ?? [];
  if (!spans.some((other) => other.start === span.start && other.end === span.end)) spans.push(span);
  map.set(text, spans);
};

// Searches in quotes or leaving a word out are left to the search itself, and give no parts
export const searchPhrases = (
  keywords: string,
  options: { welsh: boolean; places: boolean }
): SearchPhrases | undefined => {
  if (QUOTED.test(keywords) || LEFT_OUT.test(keywords)) return undefined;
  const words = wordsOf(keywords);
  const years = findYears(keywords).map(({ year, start, end }) => ({ year, span: { start, end } }));

  const values = new Map<string, Span[]>();
  for (let start = 0; start < words.length; start++) {
    for (let end = start + 1; end <= Math.min(words.length, start + MAX_RUN_WORDS); end++) {
      const run = words.slice(start, end).map((word) => word.text);
      if (run.every((word) => SMALL_WORDS.has(word))) continue;
      // a number is a candidate alone only as a year, so "19" doesn't match a value of "19" by chance
      const isYear = years.some(({ span }) => span.start === start && span.end === end);
      if (run.every((word) => /^\d+$/.test(word)) && !isYear) continue;

      const span = { start, end };
      const firsts = options.welsh ? radicalForms(run[0]) : [run[0]];
      for (const first of firsts) add(values, [first, ...run.slice(1)].join(' '), span);
    }
  }

  const places = new Map<string, Span[]>();
  if (options.places) {
    for (const { place, start, length } of findPlaces(keywords)) {
      for (const name of place.names) add(places, placeText(name), { start, end: start + length });
    }
  }
  return { values, places, years };
};

// The parts to use for one dataset, in search order: the longest first, so "Cardiff and Vale" is taken over
// "Cardiff", and then the first. A part is left out if it overlaps one taken, if its filter already has a part, or if
// it is a second place or year.
export const chooseParts = (candidates: Part[]): Part[] => {
  const sorted = [...candidates].sort((a, b) => b.end - b.start - (a.end - a.start) || a.start - b.start);
  const taken: Part[] = [];
  for (const part of sorted) {
    const overlaps = taken.some((other) => part.start < other.end && other.start < part.end);
    const filterUsed = taken.some((other) => other.column === part.column);
    const second = part.kind !== 'value' && taken.some((other) => other.kind === part.kind);
    if (!overlaps && !filterUsed && !second) taken.push(part);
  }
  return taken.sort((a, b) => a.start - b.start);
};

// The words as typed that no part covers, without small words
export const restOf = (keywords: string, parts: Span[]): string =>
  wordsOf(keywords)
    .filter((_, i) => !parts.some((part) => part.start <= i && i < part.end))
    .filter((word) => !SMALL_WORDS.has(word.text))
    .map((word) => keywords.slice(word.start, word.end))
    .join(' ');
