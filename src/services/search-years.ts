import { wordsOf } from './search-places';

export interface YearInSearch {
  year: number;
  // indexes into wordsOf(keywords), end exclusive
  start: number;
  end: number;
}

// Words that make a number a quantity ("over 2000", "2024 or more") and not a year, in English and Welsh. To be
// checked against real searches.
const QUANTITY_BEFORE = new Set(['over', 'under', 'aged', 'dros']);
const QUANTITY_AFTER = [
  ['or', 'more'],
  ['or', 'over'],
  ['or', 'less'],
  ['or', 'under'],
  ['and', 'over'],
  ['and', 'under'],
  ['plus'],
  ['neu', 'fwy'],
  ['neu', 'lai'],
  ['a', 'throsodd']
];

const YEAR = /^(19|20)\d\d$/;

export const findYears = (keywords: string): YearInSearch[] => {
  const words = wordsOf(keywords);
  const years: YearInSearch[] = [];

  for (let i = 0; i < words.length; i++) {
    if (!YEAR.test(words[i].text)) continue;
    const year = Number(words[i].text);
    let end = i + 1;

    // "2024-25", "2024/25" and "2024-2025", with a hyphen, slash or en dash, are the year they start in; any other
    // second word is not a year
    const next = words[i + 1];
    if (next && ['-', '/', '\u2013'].includes(keywords.slice(words[i].end, next.start))) {
      const following = year + 1;
      const ok = next.text === String(following) || next.text === String(following % 100).padStart(2, '0');
      if (!ok) {
        i++;
        continue;
      }
      end = i + 2;
    }

    const last = words[end - 1];
    const before = words[i - 1]?.text;
    const after = words.slice(end, end + 2).map((word) => word.text);
    const isQuantity =
      ['£', '$'].includes(keywords[words[i].start - 1]) ||
      ['%', '+'].includes(keywords[last.end]) ||
      (before !== undefined && QUANTITY_BEFORE.has(before)) ||
      QUANTITY_AFTER.some((phrase) => phrase.every((word, j) => after[j] === word));
    if (!isQuantity) years.push({ year, start: i, end });
    i = end - 1;
  }
  return years;
};
