import { findPlace, findPlaces, placeText, radicalForms } from '../../../src/services/search-places';

// SW-1374: a search for a subject in a place, such as "unemployment in Cardiff", is split into the place and the rest

const found = (keywords: string): { names: string[]; rest: string } | undefined => {
  const result = findPlace(keywords);
  return result && { names: result.place.names, rest: result.rest };
};

describe('findPlace', () => {
  it.each([
    ['unemployment in Cardiff', 'Cardiff', 'unemployment'],
    ['Annual Population Survey Powys', 'Powys', 'Annual Population Survey'],
    ['newport population', 'Newport', 'population'],
    ['population Wrexham 2024', 'Wrexham', 'population 2024'],
    ['why is unemployment high in Blaenau Gwent', 'Blaenau Gwent', 'why is unemployment high'],
    ['schools in Rhondda Cynon Taf', 'Rhondda Cynon Taf', 'schools'],
    ['house prices in neath port talbot', 'Neath Port Talbot', 'house prices'],
    ['homelessness for the Vale of Glamorgan', 'Vale of Glamorgan', 'homelessness'],
    ['waiting times Hywel Dda', 'Hywel Dda University Health Board', 'waiting times'],
    ['national survey for wales', 'Wales', 'national survey']
  ])('finds the place in "%s" as %s, leaving "%s"', (keywords, place, rest) => {
    const result = found(keywords);
    expect(result?.names).toContain(place);
    expect(result?.rest).toBe(rest);
  });

  it.each([
    ['Arolwg Blynyddol Powys', 'Powys', 'Arolwg Blynyddol'],
    ['diweithdra ym Mhowys', 'Powys', 'diweithdra'],
    ['diweithdra yng Nghaerdydd', 'Caerdydd', 'diweithdra'],
    ['teithio o Gaerdydd', 'Caerdydd', 'teithio'],
    ['ysgolion yn Abertawe', 'Abertawe', 'ysgolion'],
    ['tai ym Mhen-y-bont ar Ogwr', 'Pen-y-bont ar Ogwr', 'tai'],
    ['ysgolion yng Nghastell-nedd Port Talbot', 'Castell-nedd Port Talbot', 'ysgolion'],
    ['poblogaeth Ynys Mon', 'Ynys Môn', 'poblogaeth'],
    ['amseroedd aros Betsi Cadwaladr', 'Bwrdd Iechyd Prifysgol Betsi Cadwaladr', 'amseroedd aros']
  ])('finds the Welsh place in "%s" as %s, leaving "%s"', (keywords, place, rest) => {
    const result = found(keywords);
    expect(result?.names).toContain(place);
    expect(result?.rest).toBe(rest);
  });

  it('keeps the rest of the search as typed, so a phrase such as "o\'r" stays one', () => {
    expect(found("Arolwg Blynyddol o'r Boblogaeth Powys")?.rest).toBe("Arolwg Blynyddol o'r Boblogaeth");
    expect(found('Cyfrifiad: poblogaeth, Ynys Môn')?.rest).toBe('Cyfrifiad: poblogaeth,');
  });

  it('finds the place in a search with a lone quote, such as an inch mark, which is not a search in quotes', () => {
    expect(found('12" Powys rainfall')).toEqual({ names: ['Powys'], rest: '12" rainfall' });
  });

  it('counts a place named twice as one place', () => {
    expect(found('Cardiff buses Cardiff')?.names).toEqual(['Cardiff', 'Caerdydd']);
  });

  it('drops punctuation joining the place to the rest, so "Powys-2020" does not leave out 2020', () => {
    expect(found('Powys-2020 data')).toEqual({ names: ['Powys'], rest: '2020 data' });
  });

  it('gives every name of the place, in English and Welsh, so either can match a filter value', () => {
    expect(found('unemployment in Cardiff')?.names).toEqual(['Cardiff', 'Caerdydd']);
  });

  it('takes the longest place in the search, so a health board named after a city is not taken as the city', () => {
    expect(found('Cardiff and Vale University Health Board waiting times')?.names).toContain(
      'Cardiff and Vale University Health Board'
    );
    expect(found('Swansea Bay admissions')?.names).toContain('Swansea Bay University Health Board');
  });

  it.each([
    ['Powys', 'a place alone, which search already handles'],
    ['in Powys', 'a place and a small word alone'],
    ['general health', 'no place'],
    ['bronglais general hospital', 'a hospital, which is not on the list'],
    ['unemployment -Cardiff', 'a search that leaves a word out'],
    ['unemployment - Cardiff', 'a search that leaves a word out, with a space after the hyphen'],
    ['Cardiff Wrexham population', 'two places, as which one the search is about is not clear'],
    ['population of Wales and Powys', 'two places, one inside the other'],
    ['unemployment or Cardiff', 'a search for either of two words'],
    ['"unemployment in Cardiff"', 'a search in quotes']
  ])('finds nothing in "%s": %s', (keywords) => {
    expect(findPlace(keywords)).toBeUndefined();
  });
});

describe('placeText', () => {
  it('compares names and filter values in lower case, without accents or punctuation', () => {
    expect(placeText('Ynys Môn')).toBe('ynys mon');
    expect(placeText(' Castell-nedd  Port Talbot ')).toBe('castell nedd port talbot');
    expect(placeText("Bwrdd Iechyd Prifysgol Caerdydd a'r Fro")).toBe('bwrdd iechyd prifysgol caerdydd a r fro');
  });
});

describe('findPlaces', () => {
  it('gives every place pattern found, overlaps included', () => {
    const found = findPlaces('asthma Cardiff and Vale');
    expect(found.map(({ place, start, length }) => [place.names[0], start, length])).toEqual([
      ['Cardiff and Vale University Health Board', 1, 3],
      ['Cardiff', 1, 1]
    ]);
  });
});

describe('radicalForms', () => {
  it.each([
    ['mhowys', 'powys'],
    ['nghaerdydd', 'caerdydd'],
    ['habertawe', 'abertawe'],
    ['aerdydd', 'gaerdydd']
  ])('gives %s as a form of %s', (word, radical) => {
    expect(radicalForms(word)).toContain(radical);
  });
  it('includes the word itself', () => {
    expect(radicalForms('cardiff')).toContain('cardiff');
  });
});
