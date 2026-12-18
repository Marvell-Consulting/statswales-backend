// Places in a search, for smart search's place rule (SW-1374): "unemployment in Cardiff" also matches the datasets
// with "unemployment" in their title or summary and Cardiff as a filter value. Places are recognised from a fixed list,
// not from how publishers named their filters, which varies. A place counts only as a whole filter value, so "General"
// in "Bronglais General Hospital" is never taken for one.

export interface Place {
  // every name of the place, in English and Welsh, as written in filter values
  names: string[];
}

export interface PlaceInSearch {
  place: Place;
  // the rest of the search, without the place and any small words just before it, such as "in" or "ym"
  rest: string;
}

// Wales, its 22 councils and its 7 health boards, each with its English and Welsh names and the short names people
// search for
const PLACES: Place[] = [
  ['Wales', 'Cymru'],
  ['Isle of Anglesey', 'Ynys Môn', 'Anglesey'],
  ['Gwynedd'],
  ['Conwy'],
  ['Denbighshire', 'Sir Ddinbych'],
  ['Flintshire', 'Sir y Fflint'],
  ['Wrexham', 'Wrecsam'],
  ['Powys'],
  ['Ceredigion'],
  ['Pembrokeshire', 'Sir Benfro'],
  ['Carmarthenshire', 'Sir Gaerfyrddin'],
  ['Swansea', 'Abertawe'],
  ['Neath Port Talbot', 'Castell-nedd Port Talbot'],
  ['Bridgend', 'Pen-y-bont ar Ogwr'],
  ['Vale of Glamorgan', 'Bro Morgannwg'],
  ['Cardiff', 'Caerdydd'],
  ['Rhondda Cynon Taf', 'Rhondda Cynon Taff'],
  ['Merthyr Tydfil', 'Merthyr Tudful'],
  ['Caerphilly', 'Caerffili'],
  ['Blaenau Gwent'],
  ['Torfaen', 'Tor-faen'],
  ['Monmouthshire', 'Sir Fynwy'],
  ['Newport', 'Casnewydd'],
  ['Betsi Cadwaladr University Health Board', 'Bwrdd Iechyd Prifysgol Betsi Cadwaladr', 'Betsi Cadwaladr'],
  ['Powys Teaching Health Board', 'Bwrdd Iechyd Addysgu Powys', 'Powys Teaching'],
  ['Hywel Dda University Health Board', 'Bwrdd Iechyd Prifysgol Hywel Dda', 'Hywel Dda'],
  ['Swansea Bay University Health Board', 'Bwrdd Iechyd Prifysgol Bae Abertawe', 'Swansea Bay', 'Bae Abertawe'],
  [
    'Cardiff and Vale University Health Board',
    "Bwrdd Iechyd Prifysgol Caerdydd a'r Fro",
    'Cardiff and Vale',
    "Caerdydd a'r Fro"
  ],
  ['Cwm Taf Morgannwg University Health Board', 'Bwrdd Iechyd Prifysgol Cwm Taf Morgannwg', 'Cwm Taf Morgannwg'],
  ['Aneurin Bevan University Health Board', 'Bwrdd Iechyd Prifysgol Aneurin Bevan', 'Aneurin Bevan']
].map((names) => ({ names }));

// Words that join a place to the rest of a search, and are left out with it
export const SMALL_WORDS = new Set(['in', 'for', 'of', 'at', 'across', 'the', 'yn', 'ym', 'yng', 'o', 'i', 'y', 'yr']);

// Text as names and filter values are compared: lower case, without accents, and with any run of punctuation or
// spaces as one space, so "Castell-nedd" is "castell nedd" and "Môn" is "mon"
export const placeText = (text: string): string =>
  text
    .normalize('NFKD')
    .replace(/\p{M}/gu, '')
    .toLowerCase()
    .replace(/[^\p{L}\p{N}]+/gu, ' ')
    .trim();

// A Welsh word's mutated forms, as a place name takes after words such as "yn" ("ym Mhowys"), "o" ("o Gaerdydd") or
// "ei" ("ei Habertawe"). English names get forms nobody types, which do no harm.
const MUTATIONS: [string, string[]][] = [
  ['ll', ['l']],
  ['rh', ['r']],
  ['p', ['b', 'mh', 'ph']],
  ['t', ['d', 'nh', 'th']],
  ['c', ['g', 'ngh', 'ch']],
  ['b', ['f', 'm']],
  ['d', ['dd', 'n']],
  ['g', ['', 'ng']],
  ['m', ['f']]
];

const mutatedForms = (word: string): string[] => {
  const rule = MUTATIONS.find(([from]) => word.startsWith(from));
  const forms = rule ? rule[1].map((to) => to + word.slice(rule[0].length)) : [];
  if (/^[aeiouwy]/.test(word)) forms.push(`h${word}`);
  return [word, ...forms.filter((form) => form.length > 0)];
};

// The forms a word could be a mutation of, the reverse of mutatedForms: "mhowys" for "powys", "nghaerdydd" for
// "caerdydd". The word itself comes first. Forms that aren't words do no harm, as nothing matches them. A lost g is
// put back only before a vowel, not before l or r, to keep the forms to look up down.
export const radicalForms = (word: string): string[] => {
  const forms = new Set([word]);
  for (const [from, mutations] of MUTATIONS) {
    for (const to of mutations) {
      if (word.startsWith(to) && (to !== '' || /^[aeiouwy]/.test(word))) forms.add(from + word.slice(to.length));
    }
  }
  if (word.startsWith('h') && /^[aeiouwy]/.test(word.slice(1))) forms.add(word.slice(1));
  return [...forms];
};

// Each way a place can be written in a search, as words, the longest first
const PATTERNS: { place: Place; words: string[] }[] = PLACES.flatMap((place) =>
  place.names.flatMap((name) => {
    const [first, ...others] = placeText(name).split(' ');
    return mutatedForms(first).map((form) => ({ place, words: [form, ...others] }));
  })
).sort((a, b) => b.words.length - a.words.length);

// A search's words as typed, with where each starts and ends, and each as placeText gives it
const WORD = /[\p{L}\p{M}\p{N}]+/gu;
export const wordsOf = (keywords: string): { text: string; start: number; end: number }[] =>
  [...keywords.matchAll(WORD)].map((match) => ({
    text: placeText(match[0]),
    start: match.index,
    end: match.index + match[0].length
  }));

// Words in double quotes, as smart search treats them: a lone quote, such as an inch mark, doesn't count
export const QUOTED = /["“”][^"“”]*[\p{L}\p{N}][^"“”]*["“”]/u;
// A word left out, as websearch_to_tsquery reads it: "-Cardiff" or "- Cardiff"
export const LEFT_OUT = /(^|\s)-/;

// Every place pattern in a search, overlaps included, whatever else the search says
export const findPlaces = (keywords: string): { place: Place; start: number; length: number }[] => {
  const words = wordsOf(keywords);
  const found: { place: Place; start: number; length: number }[] = [];
  for (const { place, words: pattern } of PATTERNS) {
    for (let start = 0; start + pattern.length <= words.length; start++) {
      if (pattern.every((word, i) => words[start + i].text === word)) {
        found.push({ place, start, length: pattern.length });
      }
    }
  }
  return found;
};

// The place in a search and the rest of it as typed, or undefined if it names no place, names more than one, or is a
// place alone. A search in quotes, one that leaves a word out ("-Cardiff") and one that asks for either of two words
// ("or") are left as they are.
export const findPlace = (keywords: string): PlaceInSearch | undefined => {
  if (QUOTED.test(keywords) || LEFT_OUT.test(keywords)) return undefined;
  const words = wordsOf(keywords);
  if (words.some((word) => word.text === 'or')) return undefined;

  const found = findPlaces(keywords);
  if (found.length === 0) return undefined;

  // the longest, then the first, so "Cardiff and Vale" is the health board and not Cardiff; another place that
  // doesn't overlap it means the search names two, though the same place named again is still one
  const [place] = found.sort((a, b) => b.length - a.length || a.start - b.start);
  const overlaps = (other: { start: number; length: number }): boolean =>
    other.start < place.start + place.length && place.start < other.start + other.length;
  if (found.some((other) => other.place !== place.place && !overlaps(other))) return undefined;

  let before = place.start;
  while (before > 0 && SMALL_WORDS.has(words[before - 1].text)) before--;
  const last = place.start + place.length - 1;
  // punctuation joining the place to what follows is dropped with it, so "Powys-2020" doesn't leave "-2020", which
  // would leave 2020 out
  const after = keywords.slice(words[last].end).replace(/^[^\p{L}\p{M}\p{N}\s]+/u, '');
  const rest = `${keywords.slice(0, words[before].start)} ${after}`.replace(/\s+/g, ' ').trim();
  return wordsOf(rest).length > 0 ? { place: place.place, rest } : undefined;
};
