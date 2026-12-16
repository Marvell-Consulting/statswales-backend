import { findPlace, placeText } from '../../../src/services/search-places';

// SW-1374: a search for a subject in a place, such as "unemployment in Cardiff", is split into the place and the rest

const found = (keywords: string): { names: string[]; rest: string } | undefined => {
  const result = findPlace(keywords);
  return result && { names: result.place.names, rest: result.rest };
};

describe('findPlace', () => {
  it.each([
    ['unemployment in Cardiff', 'Cardiff', 'unemployment'],
    ['Annual Population Survey Powys', 'Powys', 'annual population survey'],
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
    ['Arolwg Blynyddol Powys', 'Powys', 'arolwg blynyddol'],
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
