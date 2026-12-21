import { config } from '../config';
import { FilterMatch } from '../dtos/search-result-dto';
import { Locale } from '../enums/locale';
import {
  FilterValueMatch,
  PublishedDatasetRepository,
  WholeValueMatch,
  YearMatch
} from '../repositories/published-dataset';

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

// Searches in quotes or leaving a word out are left to the search itself, and give no parts. A place, or a run of
// words, inside a longer place in the search is left out, as the place rule takes the longest: "Cardiff and Vale" is
// the health board, so a council's "Cardiff" doesn't match it. A search that still names two places is left alone, as
// the place rule leaves it, so the second isn't taken as an ordinary value.
export const searchPhrases = (
  keywords: string,
  options: { welsh: boolean; places: boolean }
): SearchPhrases | undefined => {
  if (QUOTED.test(keywords) || LEFT_OUT.test(keywords)) return undefined;
  const words = wordsOf(keywords);
  const years = findYears(keywords).map(({ year, start, end }) => ({ year, span: { start, end } }));

  const found = options.places
    ? findPlaces(keywords).map(({ place, start, length }) => ({ place, span: { start, end: start + length } }))
    : [];
  // the same test as findPlace: another place that doesn't overlap the longest, then first, place means two places
  const [main] = [...found].sort(
    (a, b) => b.span.end - b.span.start - (a.span.end - a.span.start) || a.span.start - b.span.start
  );
  if (
    main &&
    found.some(({ place, span }) => place !== main.place && !(span.start < main.span.end && main.span.start < span.end))
  ) {
    return undefined;
  }
  const insideLongerPlace = (span: Span): boolean =>
    found.some(
      (other) =>
        other.span.start <= span.start &&
        span.end <= other.span.end &&
        span.end - span.start < other.span.end - other.span.start
    );

  const values = new Map<string, Span[]>();
  for (let start = 0; start < words.length; start++) {
    for (let end = start + 1; end <= Math.min(words.length, start + MAX_RUN_WORDS); end++) {
      const run = words.slice(start, end).map((word) => word.text);
      if (run.every((word) => SMALL_WORDS.has(word))) continue;
      // a number is a candidate alone only as a year, so "19" doesn't match a value of "19" by chance
      const isYear = years.some(({ span }) => span.start === start && span.end === end);
      if (run.every((word) => /^\d+$/.test(word)) && !isYear) continue;

      const span = { start, end };
      if (insideLongerPlace(span)) continue;
      const firsts = options.welsh ? radicalForms(run[0]) : [run[0]];
      for (const first of firsts) add(values, [first, ...run.slice(1)].join(' '), span);
    }
  }

  const places = new Map<string, Span[]>();
  for (const { place, span } of found) {
    if (insideLongerPlace(span)) continue;
    for (const name of place.names) add(places, placeText(name), span);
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

// Words that join two parts of a search, in English and Welsh
const JOINING_WORDS = new Set(['and', 'a', 'ac']);

// The words as typed that no part covers, without small words. A joining word next to a part, or at either end of
// the search, is left out too, so "asthma and Cardiff and Vale" leaves nothing over, as "asthma Cardiff and Vale"
// does. One between two words left over stays, as it may belong to them.
export const restOf = (keywords: string, parts: Span[]): string => {
  const words = wordsOf(keywords);
  const covered = (i: number): boolean => parts.some((part) => part.start <= i && i < part.end);
  const joins = (i: number): boolean =>
    JOINING_WORDS.has(words[i].text) && (i === 0 || i === words.length - 1 || covered(i - 1) || covered(i + 1));
  return words
    .filter((word, i) => !covered(i) && !SMALL_WORDS.has(word.text) && !joins(i))
    .map((word) => keywords.slice(word.start, word.end))
    .join(' ');
};

// The most different rests one search ranks, so a long search can't make many queries
export const MAX_RESTS = 5;

export interface DimensionMatches {
  // the datasets matched by their parts that aren't already shown, in order
  ids: string[];
  // the parts chosen for every dataset with any, shown or not, so a dataset found another way can say what matched
  parts: Map<string, FilterMatch[]>;
}

const sameSpan = (a: Span, b: Span): boolean => a.start === b.start && a.end === b.end;

const partOf = (kind: PartKind, { start, end }: Span, match: FilterValueMatch): Part => ({
  kind,
  start,
  end,
  dimension: match.dimension,
  column: match.column,
  reference: match.reference,
  value: match.value
});

// A search for the rest would read "or" as either of two words, so a rest with it can't stand for the dataset's words
const asksForEither = (rest: string): boolean => wordsOf(rest).some((word) => word.text === 'or');

// The datasets that match a search by whole filter values, a place and a year, with any words left over found by
// rank, and the parts chosen for each. A dataset not in shown matches if nothing is left over and it has at least two
// parts, as a single value is left to the filter value search, or if rank finds it by the words left over. New matches
// come in the order their rest ranks them. A dataset with nothing left over takes the first position (0) in a ranking,
// so among datasets at the same position the newest comes first.
export const findDimensionMatches = async (
  locale: Locale,
  keywords: string,
  rank: (text: string) => Promise<string[]>,
  shown: Set<string>
): Promise<DimensionMatches> => {
  const phrases = searchPhrases(keywords, { welsh: !locale.includes('en'), places: config.search.places });
  if (!phrases) return { ids: [], parts: new Map() };
  const { values, places, years } = phrases;

  const [valueRows, yearRows] = await Promise.all([
    PublishedDatasetRepository.wholeValueMatches(locale, [...new Set([...values.keys(), ...places.keys()])]),
    PublishedDatasetRepository.yearMatches(locale, [...new Set(years.map(({ year }) => year))])
  ]);

  // Each dataset's candidates, and when it was first published. chooseParts keeps the first of two candidates with the
  // same span, so places go before values and values before years: "Cardiff" is then the place whenever a filter has
  // it.
  const candidates = new Map<string, Record<PartKind, Part[]>>();
  const published = new Map<string, number>();
  const candidatesOf = (row: WholeValueMatch | YearMatch): Record<PartKind, Part[]> => {
    const found = candidates.get(row.id) ?? { place: [], value: [], year: [] };
    candidates.set(row.id, found);
    published.set(row.id, row.firstPublishedAt ? new Date(row.firstPublishedAt).getTime() : 0);
    return found;
  };
  for (const row of valueRows) {
    const of = candidatesOf(row);
    for (const span of places.get(row.text) ?? []) of.place.push(partOf('place', span, row));
    for (const span of values.get(row.text) ?? []) {
      // a value that is a year written the same way, such as "2019-20", is the search's year
      const kind = years.some((year) => sameSpan(year.span, span)) ? 'year' : 'value';
      of[kind].push(partOf(kind, span, row));
    }
  }
  for (const row of yearRows) {
    const of = candidatesOf(row);
    for (const { span } of years.filter(({ year }) => year === row.year)) of.year.push(partOf('year', span, row));
  }

  const parts = new Map<string, FilterMatch[]>();
  const restIds = new Map<string, string[]>();
  const matched: { id: string; position: number }[] = [];
  for (const [id, kinds] of candidates) {
    const chosen = chooseParts([...kinds.place, ...kinds.value, ...kinds.year]);
    parts.set(
      id,
      chosen.map(({ dimension, column, reference, value }) => ({ dimension, column, reference, value }))
    );
    if (shown.has(id)) continue;

    const rest = restOf(keywords, chosen);
    if (rest === '') {
      if (chosen.length >= 2) matched.push({ id, position: 0 });
    } else if (!asksForEither(rest)) {
      const ids = restIds.get(rest);
      if (ids) ids.push(id);
      else restIds.set(rest, [id]);
    }
  }

  // The rests with the fewest words are ranked first, as their datasets matched the most of the search, then those
  // most datasets share, then the first found. Any past MAX_RESTS aren't ranked, so their datasets don't match.
  const wordCount = (rest: string): number => wordsOf(rest).length;
  const rests = [...restIds]
    .sort(([a, aIds], [b, bIds]) => wordCount(a) - wordCount(b) || bIds.length - aIds.length)
    .slice(0, MAX_RESTS);
  const rankings = await Promise.all(rests.map(([rest]) => rank(rest)));
  rests.forEach(([, ids], i) => {
    const positions = new Map(rankings[i].map((id, position) => [id, position]));
    for (const id of ids) {
      const position = positions.get(id);
      if (position !== undefined) matched.push({ id, position });
    }
  });

  matched.sort((a, b) => a.position - b.position || published.get(b.id)! - published.get(a.id)!);
  return { ids: matched.map(({ id }) => id), parts };
};
