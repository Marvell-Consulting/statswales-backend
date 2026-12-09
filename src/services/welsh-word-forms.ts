import { consumerDataSource } from '../db/consumer-source';

// A word in Postgres's text form of a search query: quoted, with any quote inside doubled
const LEXEME = /'((?:[^']|'')*)'/g;
// Only words made of letters are looked up, as the lexicon holds only those
const LETTERS = /^\p{L}+$/u;

// The words of a search query, once each, in order
export const lexemesIn = (tsquery: string): string[] => [
  ...new Set([...tsquery.matchAll(LEXEME)].map((match) => match[1].replace(/''/g, "'")))
];

// Replaces each word of a search query with a group that matches any of its forms. Operators, phrases and excluded
// words are kept, as a group can stand anywhere a word can.
export const addWordForms = (tsquery: string, forms: Map<string, string[]>): string =>
  tsquery.replace(LEXEME, (quoted, word: string) => {
    if (!LETTERS.test(word)) return quoted;
    const others = (forms.get(word) ?? []).filter((form) => form !== word && LETTERS.test(form));
    if (others.length === 0) return quoted;
    return `( ${[word, ...others].map((form) => `'${form}'`).join(' | ')} )`;
  });

// The search as a query for the Welsh text, where each word also matches every form sharing its base word in the
// lexicon, so "nghymru" finds "Cymru". The query is worked out once here, not for every dataset ranked.
export const welshWordFormsQuery = async (keywords: string): Promise<string> => {
  const [{ tsquery }] = (await consumerDataSource.query(
    `SELECT websearch_to_tsquery('simple', unaccent($1))::text AS tsquery`,
    [keywords]
  )) as { tsquery: string }[];

  const words = lexemesIn(tsquery).filter((word) => LETTERS.test(word));
  if (words.length === 0) return tsquery;

  const rows = (await consumerDataSource.query(
    `SELECT DISTINCT searched.form AS word, other.form AS form
       FROM search_word_form searched
       JOIN search_word_form other ON other.base = searched.base
      WHERE searched.form = ANY($1)
      ORDER BY 1, 2`,
    [words]
  )) as { word: string; form: string }[];

  const forms = new Map<string, string[]>();
  for (const { word, form } of rows) forms.set(word, [...(forms.get(word) ?? []), form]);
  return addWordForms(tsquery, forms);
};
