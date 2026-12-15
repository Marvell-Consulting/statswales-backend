import { wordsOf } from '../../../src/services/search-word-vectors';

describe('wordsOf', () => {
  it('gives each word of 3 or more letters once, lower case and without accents, with the form it first has', () => {
    expect(wordsOf('Dŵr yfed: Dental care, dental CARE and Ŵyau in 2019 or so')).toEqual([
      { word: 'dwr', text: 'Dŵr' },
      { word: 'yfed', text: 'yfed' },
      { word: 'dental', text: 'Dental' },
      { word: 'care', text: 'care' },
      { word: 'and', text: 'and' },
      { word: 'wyau', text: 'Ŵyau' }
    ]);
  });

  it('gives nothing for empty text', () => {
    expect(wordsOf('')).toEqual([]);
    expect(wordsOf(null)).toEqual([]);
  });
});
