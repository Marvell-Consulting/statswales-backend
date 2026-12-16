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
const SMALL_WORDS = new Set(['in', 'for', 'of', 'at', 'across', 'the', 'yn', 'ym', 'yng', 'o', 'i', 'y', 'yr']);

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

// Each way a place can be written in a search, as words, the longest first
const PATTERNS: { place: Place; words: string[] }[] = PLACES.flatMap((place) =>
  place.names.flatMap((name) => {
    const [first, ...others] = placeText(name).split(' ');
    return mutatedForms(first).map((form) => ({ place, words: [form, ...others] }));
  })
).sort((a, b) => b.words.length - a.words.length);

// The place in a search and the rest of it, or undefined if it names no place or is a place alone. A search that uses
// quotes, leaves a word out ("-Cardiff") or asks for either of two words ("or") is left as it is.
export const findPlace = (keywords: string): PlaceInSearch | undefined => {
  if (/["“”]/.test(keywords) || /(^|\s)-\S/.test(keywords)) return undefined;
  const words = placeText(keywords).split(' ').filter(Boolean);
  if (words.includes('or')) return undefined;

  let found: { place: Place; start: number; length: number } | undefined;
  for (const { place, words: pattern } of PATTERNS) {
    if (found && pattern.length <= found.length) break;
    for (let start = 0; start + pattern.length <= words.length; start++) {
      if (pattern.every((word, i) => words[start + i] === word)) {
        found = { place, start, length: pattern.length };
        break;
      }
    }
  }
  if (!found) return undefined;

  let before = found.start;
  while (before > 0 && SMALL_WORDS.has(words[before - 1])) before--;
  const rest = [...words.slice(0, before), ...words.slice(found.start + found.length)];
  return rest.length > 0 ? { place: found.place, rest: rest.join(' ') } : undefined;
};
