import { addWordForms, lexemesIn } from '../../../src/services/welsh-word-forms';

describe('lexemesIn', () => {
  it('lists each word of a search query once, in order', () => {
    expect(lexemesIn(`'ledled' <-> 'nghymru' & !'bws' & 'nghymru'`)).toEqual(['ledled', 'nghymru', 'bws']);
  });

  it('reads a word with a doubled quote as one word', () => {
    expect(lexemesIn(`'o''r' & 'iechyd'`)).toEqual([`o'r`, 'iechyd']);
  });

  it('lists nothing for an empty query', () => {
    expect(lexemesIn('')).toEqual([]);
  });
});

describe('addWordForms', () => {
  const forms = new Map([
    ['nghymru', ['chymru', 'cymru', 'gymru', 'nghymru']],
    ['ddeintyddol', ['ddeintyddol', 'deintyddol']]
  ]);

  it('lets each word match any form that shares its base word', () => {
    expect(addWordForms(`'nghymru' & 'ddeintyddol'`, forms)).toBe(
      `( 'nghymru' | 'chymru' | 'cymru' | 'gymru' ) & ( 'ddeintyddol' | 'deintyddol' )`
    );
  });

  it('leaves words with no other forms as they are', () => {
    expect(addWordForms(`'iechyd' & 'nghymru'`, forms)).toBe(`'iechyd' & ( 'nghymru' | 'chymru' | 'cymru' | 'gymru' )`);
  });

  it('keeps phrases, OR and excluded words', () => {
    expect(addWordForms(`'ledled' <-> 'nghymru' | 'bws' & !'ddeintyddol'`, forms)).toBe(
      `'ledled' <-> ( 'nghymru' | 'chymru' | 'cymru' | 'gymru' ) | 'bws' & !( 'ddeintyddol' | 'deintyddol' )`
    );
  });

  it('leaves a word with a quote in it as it is', () => {
    const withQuote = new Map([[`o'r`, ['o', 'or']]]);
    expect(addWordForms(`'o''r' & 'iechyd'`, withQuote)).toBe(`'o''r' & 'iechyd'`);
  });

  it('returns an empty query unchanged', () => {
    expect(addWordForms('', forms)).toBe('');
  });
});
