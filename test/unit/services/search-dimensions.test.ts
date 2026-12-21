import { chooseParts, MAX_RUN_WORDS, Part, restOf, searchPhrases } from '../../../src/services/search-dimensions';

// SW-1374: the parts of a search that can match a whole filter value, a place or a year

describe('searchPhrases', () => {
  const en = { welsh: false, places: true };

  it('gives every run of words up to MAX_RUN_WORDS as a candidate value', () => {
    const { values } = searchPhrases('asthma Cardiff and Vale', en)!;
    expect(values.get('asthma')).toEqual([{ start: 0, end: 1 }]);
    expect(values.get('asthma cardiff and vale')).toEqual([{ start: 0, end: 4 }]);
    expect(MAX_RUN_WORDS).toBe(6);
    expect(searchPhrases('a b c d e f g', en)!.values.has('a b c d e f g')).toBe(false);
  });

  it('gives the names of each place in the search, with where it is', () => {
    const { places } = searchPhrases('asthma Cardiff and Vale', en)!;
    expect(places.get('cardiff and vale university health board')).toEqual([{ start: 1, end: 4 }]);
    // Cardiff is inside Cardiff and Vale, so is left out
    expect(places.get('caerdydd')).toBeUndefined();
  });

  it('leaves out values inside a longer place, as the place rule takes the longest', () => {
    const { values } = searchPhrases('asthma Cardiff and Vale', en)!;
    expect(values.has('cardiff')).toBe(false);
    expect(values.has('and vale')).toBe(false);
    // the whole place, and runs that only partly overlap it, are kept
    expect(values.get('cardiff and vale')).toEqual([{ start: 1, end: 4 }]);
    expect(values.get('asthma cardiff')).toEqual([{ start: 0, end: 2 }]);
  });

  it('keeps a place no longer place covers', () => {
    expect(searchPhrases('asthma Cardiff', en)!.places.get('caerdydd')).toEqual([{ start: 1, end: 2 }]);
  });

  it('gives no places with the place rule off', () => {
    expect(searchPhrases('asthma Cardiff', { welsh: false, places: false })!.places.size).toBe(0);
    // so no value is left out for being inside one
    expect(searchPhrases('asthma Cardiff and Vale', { welsh: false, places: false })!.values.has('cardiff')).toBe(true);
  });

  it('never gives a number alone as a value, apart from a year', () => {
    const { values, years } = searchPhrases('wimd 19 pupils 2019-20', en)!;
    expect(values.has('19')).toBe(false);
    expect(values.has('wimd 19')).toBe(true);
    expect(values.get('2019 20')).toEqual([{ start: 3, end: 5 }]);
    expect(years).toEqual([{ year: 2019, span: { start: 3, end: 5 } }]);
  });

  it('never gives small words alone as a value', () => {
    expect(searchPhrases('asthma in Cardiff', en)!.values.has('in')).toBe(false);
  });

  it('reads the first word of a run as a mutated Welsh word on the Welsh site', () => {
    expect(searchPhrases('asthma yng Nghaerdydd', { welsh: true, places: true })!.values.has('caerdydd')).toBe(true);
  });

  it('does not on the English site', () => {
    expect(searchPhrases('fall in prices', en)!.values.has('ball')).toBe(false);
  });

  it('keeps the word or, so "2024 or more" can match a whole value', () => {
    expect(searchPhrases('households 2024 or more', en)!.values.has('2024 or more')).toBe(true);
  });

  it('leaves a search naming two places alone, but not with the place rule off', () => {
    expect(searchPhrases('Cardiff Wrexham population', en)).toBeUndefined();
    expect(searchPhrases('Cardiff Wrexham population', { welsh: false, places: false })).not.toBeUndefined();
  });

  it('counts a place inside a longer place, or named twice, as one place', () => {
    expect(searchPhrases('asthma Cardiff and Vale', en)!.places.size).toBeGreaterThan(0);
    expect(searchPhrases('Cardiff population Cardiff', en)).not.toBeUndefined();
  });

  it.each(['"asthma" Cardiff', 'asthma -Cardiff'])('leaves %s alone', (text) => {
    expect(searchPhrases(text, en)).toBeUndefined();
  });
});

describe('chooseParts', () => {
  const part = (kind: Part['kind'], start: number, end: number, column: string, value = ''): Part => ({
    kind,
    start,
    end,
    dimension: column,
    column,
    reference: value,
    value
  });

  it('takes the longest first and drops parts that overlap it', () => {
    // "cardiff and vale" (place) over "cardiff" (value)
    const chosen = chooseParts([
      part('value', 1, 2, 'Local authority', 'Cardiff'),
      part('place', 1, 4, 'Area', 'Cardiff and Vale')
    ]);
    expect(chosen.map((p) => p.kind)).toEqual(['place']);
  });

  it('takes one part from each filter', () => {
    // Asthma and Diabetes, both Register: only the first
    const chosen = chooseParts([
      part('value', 0, 1, 'Register', 'Asthma'),
      part('value', 2, 3, 'Register', 'Diabetes')
    ]);
    expect(chosen.map((p) => p.value)).toEqual(['Asthma']);
  });

  it('takes at most one place and one year', () => {
    const chosen = chooseParts([
      part('place', 0, 1, 'Area', 'Cardiff'),
      part('place', 2, 3, 'Area2', 'Wrexham'),
      part('year', 4, 5, 'Year', '2020'),
      part('year', 6, 7, 'Year2', '2021')
    ]);
    expect(chosen.map((p) => p.value)).toEqual(['Cardiff', '2020']);
  });

  it('gives the parts in search order', () => {
    const chosen = chooseParts([part('year', 0, 1, 'Year', '2020'), part('value', 3, 5, 'Sex', 'All persons')]);
    expect(chosen.map((p) => p.start)).toEqual([0, 3]);
  });
});

describe('restOf', () => {
  it('gives the words no part covers', () => {
    expect(
      restOf('population Wrexham 2024', [
        { start: 1, end: 2 },
        { start: 2, end: 3 }
      ])
    ).toBe('population');
  });

  it('leaves out small words', () => {
    expect(
      restOf('asthma in Cardiff and Vale', [
        { start: 0, end: 1 },
        { start: 2, end: 5 }
      ])
    ).toBe('');
  });

  it('leaves out a joining word next to a part', () => {
    expect(
      restOf('asthma and Cardiff and Vale', [
        { start: 0, end: 1 },
        { start: 2, end: 5 }
      ])
    ).toBe('');
    expect(restOf('Wrexham and population', [{ start: 0, end: 1 }])).toBe('population');
    expect(restOf('tai ac Wrecsam', [{ start: 2, end: 3 }])).toBe('tai');
  });

  it('keeps a joining word between two words left over', () => {
    expect(restOf('health and safety Wrexham', [{ start: 3, end: 4 }])).toBe('health and safety');
  });

  it('keeps the word or', () => {
    expect(restOf('asthma or Wrexham', [{ start: 2, end: 3 }])).toBe('asthma or');
  });
});
