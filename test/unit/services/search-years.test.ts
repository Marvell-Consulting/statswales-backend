import { findYears } from '../../../src/services/search-years';

describe('findYears', () => {
  it('finds a four-digit year as a whole word', () => {
    expect(findYears('population Wrexham 2024')).toEqual([{ year: 2024, start: 2, end: 3 }]);
  });
  it.each(['2024-25', '2024/25', '2024-2025'])('finds %s as the year it starts in', (text) => {
    expect(findYears(`pupils ${text}`)).toEqual([{ year: 2024, start: 1, end: 3 }]);
  });
  it.each(['2019-23', '2024-2026', '2024/26'])('does not take %s for a year', (text) => {
    expect(findYears(`pupils ${text}`)).toEqual([]);
  });
  it.each(['1899', '2100', '20245', 'wimd 19'])('does not take %s for a year', (text) => {
    expect(findYears(text)).toEqual([]);
  });
  it.each([
    'households 2024 or more',
    'aged 2000 and over',
    'over 2000',
    '£2024',
    '2024%',
    '2024+',
    'tai 2024 neu fwy'
  ])('does not take a quantity in "%s" for a year', (text) => {
    expect(findYears(text)).toEqual([]);
  });
  it('finds a year written with an en dash', () => {
    expect(findYears('pupils 2024\u2013' + '25')).toEqual([{ year: 2024, start: 1, end: 3 }]);
  });

  it('finds each year in a search with two', () => {
    expect(findYears('2023 and 2024').map((y) => y.year)).toEqual([2023, 2024]);
  });
  it('finds the year after a month or quarter, as only the year is a part', () => {
    expect(findYears('Q1 2024')).toEqual([{ year: 2024, start: 1, end: 2 }]);
  });
});
