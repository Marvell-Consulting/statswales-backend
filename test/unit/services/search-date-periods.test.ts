import i18next from 'i18next';

import { YearType } from '../../../src/enums/year-type';
import { DateExtractor } from '../../../src/extractors/date-extractor';
import { dateDimensionReferenceTableCreator } from '../../../src/services/date-matching';
import { DatePeriodRow, periodsToIndex } from '../../../src/services/search-date-periods';

const period = (
  reference: string,
  start: string,
  end: string,
  type = 'Calendar Year',
  language = 'en-gb'
): DatePeriodRow => ({
  reference,
  language,
  description: reference,
  start_date: start,
  end_date: end,
  date_type: type
});

const monthlyPeriod = (firstYear: number, i: number): DatePeriodRow => {
  const start = new Date(Date.UTC(firstYear, i, 1));
  const end = new Date(Date.UTC(firstYear, i + 1, 0));
  const iso = (d: Date) => d.toISOString().slice(0, 10);
  return period(iso(start), iso(start), iso(end), 'Calendar Month');
};

describe('periodsToIndex', () => {
  it('stores a year-long period under the year it starts in', () => {
    const rows = [
      period('2023', '2023-01-01', '2023-12-31'),
      period('202425', '2024-04-01', '2025-03-31', 'Financial Year')
    ];
    expect(periodsToIndex(rows).map((p) => [p.year, p.reference, p.year_long])).toEqual([
      [2023, '2023', true],
      [2024, '202425', true]
    ]);
  });

  it('stores a rolling year under the year it ends in', () => {
    const rows = [period('YE0625', '2024-07-01', '2025-06-30', 'Rolling Year')];
    expect(periodsToIndex(rows)[0].year).toBe(2025);
  });

  it('stores a year-ending rolling year under the year it ends in', () => {
    const rows = [period('YE0625', '2024-07-01', '2025-06-30', 'Year ending')];
    expect(periodsToIndex(rows)[0].year).toBe(2025);
  });

  it('stores a Welsh year-ending rolling year under the year it ends in', () => {
    const rows = [period('YE0625', '2024-07-01', '2025-06-30', 'Blwyddyn yn gorffen', 'cy-gb')];
    expect(periodsToIndex(rows)[0].year).toBe(2025);
  });

  // The date table creator takes its labels from i18next, which loads them in the background
  beforeAll(async () => {
    if (!i18next.isInitialized) await new Promise((resolve) => i18next.on('initialized', resolve));
  });

  // The date type a cube stores is the label the date table is built with, so these build the table as a cube does
  it.each<[string, DateExtractor, string]>([
    ['a rolling year format', { type: YearType.Rolling, yearFormat: 'YYYYYY', startDay: 1, startMonth: 7 }, '202425'],
    ['a year ending code', { type: YearType.Rolling, dateFormat: 'dd/MM/yyyy' }, 'YE30/06/2025']
  ])('stores a rolling year built from %s under the year it ends in', (_name, extractor, dateCode) => {
    const rows = dateDimensionReferenceTableCreator(extractor, [{ dateCode }]).map((item) => ({
      reference: item.dateCode,
      language: item.lang,
      description: item.description,
      start_date: item.start.toISOString().slice(0, 10),
      end_date: item.end.toISOString().slice(0, 10),
      date_type: item.type
    }));

    expect(rows.map((row) => row.language).sort()).toEqual(['cy-gb', 'en-gb']);
    expect(periodsToIndex(rows).map((p) => [p.language, p.year])).toEqual([
      ['en-GB', 2025],
      ['cy-GB', 2025]
    ]);
  });

  it('keeps a calendar year over a rolling year that ends in the same year', () => {
    const rows = [
      period('YE0625', '2024-07-01', '2025-06-30', 'Rolling Year'),
      period('2025', '2025-01-01', '2025-12-31')
    ];
    expect(periodsToIndex(rows).map((p) => [p.year, p.reference])).toEqual([[2025, '2025']]);
  });

  it('stores a Welsh rolling year under the year it ends in', () => {
    const rows = [period('YE0625', '2024-07-01', '2025-06-30', 'Blwyddyn Dreigl', 'cy-gb')];
    expect(periodsToIndex(rows)[0].year).toBe(2025);
  });

  it('stores only the year-long periods of a filter that has them', () => {
    const rows = [
      period('2024', '2024-01-01', '2024-12-31'),
      period('2024Q1', '2024-01-01', '2024-03-31', 'Calendar Quarter')
    ];
    expect(periodsToIndex(rows).map((p) => p.reference)).toEqual(['2024']);
  });

  it('stores the first period of each year of a filter with no year-long periods', () => {
    const rows = [
      period('202402', '2024-02-01', '2024-02-29'),
      period('202401', '2024-01-01', '2024-01-31'),
      period('202501', '2025-01-01', '2025-01-31')
    ];
    expect(periodsToIndex(rows).map((p) => [p.year, p.reference, p.year_long])).toEqual([
      [2024, '202401', false],
      [2025, '202501', false]
    ]);
  });

  it('stores at most one row for each language and year, however long the series', () => {
    const rows = Array.from({ length: 600 }, (_, i) => monthlyPeriod(1975, i));
    expect(periodsToIndex(rows)).toHaveLength(50);
  });

  it('keeps each language apart, with the language stored as titles are', () => {
    const rows = [
      period('2024', '2024-01-01', '2024-12-31'),
      period('2024', '2024-01-01', '2024-12-31', 'Blwyddyn Galendr', 'cy-gb')
    ];
    expect(
      periodsToIndex(rows)
        .map((p) => p.language)
        .sort()
    ).toEqual(['cy-GB', 'en-GB']);
  });

  it('leaves out a period with no description or reference, and keeps the rest', () => {
    const rows = [
      period('2023', '2023-01-01', '2023-12-31'),
      { ...period('2024', '2024-01-01', '2024-12-31'), description: null as unknown as string },
      { ...period('2025', '2025-01-01', '2025-12-31'), reference: null as unknown as string }
    ];
    expect(periodsToIndex(rows).map((p) => p.year)).toEqual([2023]);
  });

  it('stores nothing for rows with no dates', () => {
    const rows = [{ ...period('x', '2024-01-01', '2024-12-31'), start_date: null as unknown as string }];
    expect(periodsToIndex(rows)).toEqual([]);
  });
});
