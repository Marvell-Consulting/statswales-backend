import {
  SpellingCandidate,
  applyCorrections,
  chooseCorrections,
  editDistance,
  isNeighbourSwap,
  neighbourSwaps,
  wordsToCheck
} from '../../../src/services/spelling';

const candidate = (word: string, other: string, extra: Partial<SpellingCandidate> = {}): SpellingCandidate => ({
  word,
  candidate: other,
  similarity: 0.5,
  frequency: 1,
  welsh: false,
  english: true,
  ...extra
});

describe('wordsToCheck', () => {
  it('gives each word of 3 letters or more once, lower case and without accents', () => {
    expect(wordsToCheck('Censis censis of an Ôl -bws "Dŵr glan"')).toEqual(['censis', 'bws', 'dwr', 'glan']);
  });

  it('splits the search into words as applyCorrections does, skipping words with letters that have no plain form', () => {
    expect(wordsToCheck('censisß łodz census2021')).toEqual(['census']);
  });

  it('gives nothing for a search with no words in it', () => {
    expect(wordsToCheck('!!! 2021')).toEqual([]);
  });

  it('skips words longer than 30 letters', () => {
    expect(wordsToCheck(`censis ${'a'.repeat(30)} ${'b'.repeat(31)}`)).toEqual(['censis', 'a'.repeat(30)]);
  });
});

describe('neighbourSwaps', () => {
  it('gives the word with each pair of neighbouring letters swapped, leaving out the word itself', () => {
    expect(neighbourSwaps('tia')).toEqual(['ita', 'tai']);
    expect(neighbourSwaps('oot')).toEqual(['oto']);
  });
});

describe('editDistance', () => {
  it.each([
    ['census', 'census', 0],
    ['censis', 'census', 1],
    ['cnesus', 'census', 1],
    ['cenus', 'census', 1],
    ['censuss', 'census', 1],
    ['pasenjer', 'passenger', 2],
    ['kitten', 'sitting', 3]
  ])('counts %s to %s as %d changes, a swap of neighbouring letters as 1', (a, b, expected) => {
    expect(editDistance(a, b)).toBe(expected);
  });
});

describe('isNeighbourSwap', () => {
  it('is true only when the words differ by one swap of neighbouring letters', () => {
    expect(isNeighbourSwap('tia', 'tai')).toBe(true);
    expect(isNeighbourSwap('bsu', 'bus')).toBe(true);
    expect(isNeighbourSwap('bux', 'bus')).toBe(false);
    expect(isNeighbourSwap('bus', 'bus')).toBe(false);
    expect(isNeighbourSwap('abcd', 'badc')).toBe(false);
  });
});

describe('chooseCorrections', () => {
  it('corrects a word to the closest candidate', () => {
    const corrections = chooseCorrections(
      [candidate('censis', 'census'), candidate('censis', 'centres', { frequency: 50 })],
      'en'
    );
    expect(corrections).toEqual(new Map([['censis', 'census']]));
  });

  it('prefers the word the catalogue uses most when candidates are equally close', () => {
    const corrections = chooseCorrections(
      [candidate('hosue', 'house', { frequency: 2 }), candidate('hosue', 'hose', { frequency: 9 })],
      'en'
    );
    expect(corrections.get('hosue')).toBe('hose');
  });

  it("prefers a word in the site's language when candidates are equally close, before how often the catalogue uses them", () => {
    const rows = [
      candidate('fusnds', 'funds', { frequency: 9, english: true, welsh: false }),
      candidate('fusnds', 'fusnes', { frequency: 0, english: false, welsh: true })
    ];
    expect(chooseCorrections(rows, 'cy').get('fusnds')).toBe('fusnes');
    expect(chooseCorrections(rows, 'en').get('fusnds')).toBe('funds');
  });

  it("still prefers a closer word in the other language to a further one in the site's language", () => {
    const rows = [
      candidate('deprivatoin', 'deprivation', { english: true, welsh: false }),
      candidate('deprivatoin', 'deprivatoinau', { english: false, welsh: true })
    ];
    expect(chooseCorrections(rows, 'cy').get('deprivatoin')).toBe('deprivation');
  });

  it('corrects a word 2 letters out only to a word the catalogue uses', () => {
    expect(chooseCorrections([candidate('pasenjer', 'passenger', { frequency: 0 })], 'en').size).toBe(0);
    expect(chooseCorrections([candidate('pasenjer', 'passenger', { frequency: 3 })], 'en').get('pasenjer')).toBe(
      'passenger'
    );
  });

  it('never corrects a word more than 2 letters out', () => {
    expect(chooseCorrections([candidate('kitten', 'sitting', { frequency: 9 })], 'en').size).toBe(0);
  });

  it('corrects a word of 4 letters or fewer only when 2 neighbouring letters were swapped', () => {
    expect(chooseCorrections([candidate('bsu', 'bus')], 'en').get('bsu')).toBe('bus');
    expect(chooseCorrections([candidate('bux', 'bus')], 'en').size).toBe(0);
    expect(chooseCorrections([candidate('copd', 'cod')], 'en').size).toBe(0);
  });

  it('picks the same word whatever order the candidates come in', () => {
    const rows = [candidate('cta', 'cat', { similarity: 0.2 }), candidate('cta', 'act', { similarity: 0.2 })];
    expect(chooseCorrections(rows, 'en')).toEqual(chooseCorrections([...rows].reverse(), 'en'));
  });
});

describe('applyCorrections', () => {
  it('swaps in each corrected word and keeps the rest of the search as typed', () => {
    const corrections = new Map([
      ['censis', 'census'],
      ['bws', 'bus']
    ]);
    expect(applyCorrections('"Censis results" -bws 2021', corrections)).toBe('"census results" -bus 2021');
  });

  it('finds a corrected word however it was typed', () => {
    expect(applyCorrections('CENSÍS', new Map([['censis', 'census']]))).toBe('census');
  });
});
