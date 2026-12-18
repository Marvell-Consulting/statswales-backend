import { dbManager } from '../../../../src/db/database-manager';
import { User } from '../../../../src/entities/user/user';
import { UserGroup } from '../../../../src/entities/user/user-group';
import { UserGroupRole } from '../../../../src/entities/user/user-group-role';
import { GroupRole } from '../../../../src/enums/group-role';
import { FactTableColumnType } from '../../../../src/enums/fact-table-column-type';
import { DimensionType } from '../../../../src/enums/dimension-type';
import { Locale } from '../../../../src/enums/locale';
import { ensureWorkerDataSources, resetDatabase } from '../../../helpers/reset-database';
import { getTestUser, getTestUserGroup } from '../../../helpers/get-test-user';
import { LookupRow, seedPublishedDataset } from '../../../helpers/seed-published-dataset';
import BlobStorage from '../../../../src/services/blob-storage';
import { copyFilterValues } from '../../../../src/services/search-filter-values';
import { copyDatePeriods } from '../../../../src/services/search-date-periods';
import { PublishedDatasetRepository, WholeValueMatch, YearMatch } from '../../../../src/repositories/published-dataset';
import { findDimensionMatches, MAX_RESTS } from '../../../../src/services/search-dimensions';
import { keywordSearch } from '../../../../src/services/smart-search';
import { config } from '../../../../src/config';

jest.mock('../../../../src/services/blob-storage');
BlobStorage.prototype.listFiles = jest.fn().mockReturnValue([]);
BlobStorage.prototype.loadBuffer = jest.fn();

// SW-1374: smart search by filter value and year uses the copied filter values and date periods

const user: User = getTestUser('search dimensions test user');
let userGroup = getTestUserGroup('Search Dimensions Test Group');

const DS_ASTHMA = '66666666-6666-4666-8666-666666666661';
const DS_POP = '66666666-6666-4666-8666-666666666662';
const DS_PRICES = '66666666-6666-4666-8666-666666666663';
const DS_SCHEDULED = '66666666-6666-4666-8666-666666666664';
const DS_PUPILS = '66666666-6666-4666-8666-666666666665';
const DS_HOUSEHOLDS = '66666666-6666-4666-8666-666666666666';

const ONE_DAY_MS = 24 * 60 * 60 * 1000;

const bilingual = (reference: string, en: string, cy: string, sortOrder: number): LookupRow[] => [
  { reference, description: en, language: 'en', sortOrder },
  { reference, description: cy, language: 'cy', sortOrder }
];

const registerRows: LookupRow[] = [
  ...bilingual('A', 'Asthma', 'Asthma', 1),
  ...bilingual('D', 'Diabetes', 'Diabetes', 2)
];
const healthBoardRows: LookupRow[] = bilingual(
  'W1',
  'Cardiff and Vale University Health Board',
  'Bwrdd Iechyd Prifysgol Caerdydd a’r Fro',
  1
);
const areaRows: LookupRow[] = [
  ...bilingual('W1', 'Wrexham', 'Wrecsam', 1),
  ...bilingual('W2', 'Ynys Môn', 'Ynys Môn', 2)
];

const period = (reference: string, en: string, cy: string, dates: Partial<LookupRow>, sortOrder: number) => [
  { reference, description: en, language: 'en' as const, dateType: 'Calendar Year', sortOrder, ...dates },
  { reference, description: cy, language: 'cy' as const, dateType: 'Blwyddyn Galendr', sortOrder, ...dates }
];
const yearRows: LookupRow[] = [
  ...period('2023', '2023', '2023', { startDate: '2023-01-01', endDate: '2023-12-31' }, 1),
  ...period('2024', '2024', '2024', { startDate: '2024-01-01', endDate: '2024-12-31' }, 2)
];

const MONTHS = [
  'January',
  'February',
  'March',
  'April',
  'May',
  'June',
  'July',
  'August',
  'September',
  'October'
].concat(['November', 'December']);
// January 2024 to March 2025
const monthRows: LookupRow[] = Array.from({ length: 15 }, (_, i) => {
  const year = 2024 + Math.floor(i / 12);
  const month = i % 12;
  const pad = (n: number): string => String(n).padStart(2, '0');
  const lastDay = new Date(Date.UTC(year, month + 1, 0)).getUTCDate();
  return period(
    `${year}${pad(month + 1)}`,
    `${MONTHS[month]} ${year}`,
    `${MONTHS[month]} ${year}`,
    {
      startDate: `${year}-${pad(month + 1)}-01`,
      endDate: `${year}-${pad(month + 1)}-${pad(lastDay)}`,
      dateType: 'Month'
    },
    i + 1
  );
}).flat();

// one more school than a filter can have and still be searched
const schoolRows: LookupRow[] = [
  ...bilingual('S0', 'Ysgol Gymraeg', 'Ysgol Gymraeg', 1),
  ...Array.from({ length: 100 }, (_, i) => bilingual(`S${i + 1}`, `School ${i + 1}`, `Ysgol ${i + 1}`, i + 2)).flat()
];
// years loaded as an ordinary list, not a date filter
const schoolYearRows: LookupRow[] = [
  ...bilingual('2019-20', '2019-20', '2019-20', 1),
  ...bilingual('2018', '2018', '2018', 2)
];
const sizeRows: LookupRow[] = [...bilingual('L', '2024 or more', '2024 neu fwy', 1), ...bilingual('S', '1', '1', 2)];

const column = (name: string, columnType = FactTableColumnType.Dimension) => ({
  name,
  datatype: 'VARCHAR',
  columnType
});
const measureColumns = [
  column('MeasureCode', FactTableColumnType.Measure),
  { name: 'Data', datatype: 'DOUBLE PRECISION', columnType: FactTableColumnType.DataValues },
  column('NoteCode', FactTableColumnType.NoteCodes)
];

describe('Smart search by filter value and year', () => {
  beforeAll(async () => {
    await ensureWorkerDataSources();
    await resetDatabase();
    userGroup = await dbManager.getPublisherDataSource().getRepository(UserGroup).save(userGroup);
    user.groupRoles = [UserGroupRole.create({ group: userGroup, roles: [GroupRole.Editor] })];
    await user.save();

    const seeds = [
      {
        datasetId: DS_ASTHMA,
        title: { en: 'Health conditions', cy: 'Cyflyrau iechyd' },
        factColumns: [column('RegisterCode'), column('BoardCode'), ...measureColumns],
        rowBuilder: (i: number): unknown[] => [i ? 'D' : 'A', 'W1', 'count', i + 1, null],
        rowCount: 2,
        dimensions: [
          {
            factTableColumn: 'RegisterCode',
            lookupTableId: 'c1c1c1c1-0000-4000-8000-000000000001',
            name: { en: 'Register', cy: 'Cofrestr' },
            lookupRows: registerRows
          },
          {
            factTableColumn: 'BoardCode',
            lookupTableId: 'c1c1c1c1-0000-4000-8000-000000000002',
            name: { en: 'Health board', cy: 'Bwrdd iechyd' },
            lookupRows: healthBoardRows
          }
        ]
      },
      {
        datasetId: DS_POP,
        title: { en: 'Population', cy: 'Poblogaeth' },
        factColumns: [column('AreaCode'), column('YearCode'), ...measureColumns],
        rowBuilder: (i: number): unknown[] => [i % 2 ? 'W2' : 'W1', i < 2 ? '2023' : '2024', 'count', i + 1, null],
        rowCount: 4,
        dimensions: [
          {
            factTableColumn: 'AreaCode',
            lookupTableId: 'c2c2c2c2-0000-4000-8000-000000000001',
            name: { en: 'Area', cy: 'Ardal' },
            lookupRows: areaRows
          },
          {
            factTableColumn: 'YearCode',
            type: DimensionType.DatePeriod,
            lookupTableId: 'c2c2c2c2-0000-4000-8000-000000000002',
            name: { en: 'Year', cy: 'Blwyddyn' },
            lookupRows: yearRows
          }
        ],
        publishAt: new Date(Date.now() - ONE_DAY_MS)
      },
      {
        datasetId: DS_PRICES,
        title: { en: 'House prices by month', cy: 'Prisiau tai fesul mis' },
        factColumns: [column('MonthCode'), ...measureColumns],
        rowBuilder: (i: number): unknown[] => [monthRows[i * 2].reference, 'count', i + 1, null],
        rowCount: 15,
        dimensions: [
          {
            factTableColumn: 'MonthCode',
            type: DimensionType.DatePeriod,
            lookupTableId: 'c3c3c3c3-0000-4000-8000-000000000001',
            name: { en: 'Month', cy: 'Mis' },
            lookupRows: monthRows
          }
        ],
        publishAt: new Date(Date.now() - 2 * ONE_DAY_MS)
      },
      {
        // not published yet, so the site doesn't show it
        datasetId: DS_SCHEDULED,
        title: { en: 'Council tax', cy: 'Treth gyngor' },
        factColumns: [column('AreaCode'), ...measureColumns],
        rowBuilder: (i: number): unknown[] => [i ? 'W2' : 'W1', 'count', i + 1, null],
        rowCount: 2,
        dimensions: [
          {
            factTableColumn: 'AreaCode',
            lookupTableId: 'c4c4c4c4-0000-4000-8000-000000000001',
            name: { en: 'Area', cy: 'Ardal' },
            lookupRows: areaRows
          }
        ],
        publishAt: new Date(Date.now() + 7 * ONE_DAY_MS)
      },
      {
        datasetId: DS_PUPILS,
        title: { en: 'Pupils in schools', cy: 'Disgyblion mewn ysgolion' },
        factColumns: [column('SchoolCode'), column('YearCode'), ...measureColumns],
        rowBuilder: (i: number): unknown[] => [`S${i}`, i % 2 ? '2018' : '2019-20', 'count', i + 1, null],
        rowCount: 101,
        dimensions: [
          {
            factTableColumn: 'SchoolCode',
            lookupTableId: 'c5c5c5c5-0000-4000-8000-000000000001',
            name: { en: 'School', cy: 'Ysgol' },
            lookupRows: schoolRows
          },
          {
            factTableColumn: 'YearCode',
            lookupTableId: 'c5c5c5c5-0000-4000-8000-000000000002',
            name: { en: 'Year', cy: 'Blwyddyn' },
            lookupRows: schoolYearRows
          }
        ],
        publishAt: new Date(Date.now() - 3 * ONE_DAY_MS)
      },
      {
        datasetId: DS_HOUSEHOLDS,
        title: { en: 'Households by size', cy: 'Aelwydydd yn ôl maint' },
        factColumns: [column('SizeCode'), ...measureColumns],
        rowBuilder: (i: number): unknown[] => [i ? 'S' : 'L', 'count', i + 1, null],
        rowCount: 2,
        dimensions: [
          {
            factTableColumn: 'SizeCode',
            lookupTableId: 'c6c6c6c6-0000-4000-8000-000000000001',
            name: { en: 'Size', cy: 'Maint' },
            lookupRows: sizeRows
          }
        ],
        publishAt: new Date(Date.now() - 4 * ONE_DAY_MS)
      }
    ];
    for (const [i, seed] of seeds.entries()) {
      const revisionId = `66666666-6666-4666-8666-aaaaaaaaaaa${i + 1}`;
      await seedPublishedDataset({
        user,
        revisionId,
        dataTableId: `66666666-6666-4666-8666-bbbbbbbbbbb${i + 1}`,
        ...seed
      });
      await copyFilterValues(revisionId);
      await copyDatePeriods(revisionId);
    }
  }, 120_000);

  describe('the value queries', () => {
    it('finds a filter value that is the given text as a whole', async () => {
      const matches = await PublishedDatasetRepository.wholeValueMatches(Locale.English, ['asthma']);

      expect(matches).toEqual([
        expect.objectContaining({
          id: DS_ASTHMA,
          dimension: 'Register',
          value: 'Asthma',
          text: 'asthma',
          firstPublishedAt: expect.any(Date)
        })
      ]);
    });

    it('compares without accents', async () => {
      const matches = await PublishedDatasetRepository.wholeValueMatches(Locale.English, ['ynys mon']);

      expect(matches).toEqual([expect.objectContaining({ id: DS_POP, dimension: 'Area', value: 'Ynys Môn' })]);
    });

    it('does not find a value that only contains the text', async () => {
      expect(await PublishedDatasetRepository.wholeValueMatches(Locale.English, ['cardiff and vale'])).toEqual([]);
    });

    it('does not find the values of a revision the site does not show yet', async () => {
      const matches = await PublishedDatasetRepository.wholeValueMatches(Locale.English, ['wrexham']);

      expect(matches.map((m) => m.id)).toEqual([DS_POP]);
    });

    it('finds nothing for no text', async () => {
      expect(await PublishedDatasetRepository.wholeValueMatches(Locale.English, [])).toEqual([]);
    });

    it('finds a year-long period of the given year', async () => {
      const matches = await PublishedDatasetRepository.yearMatches(Locale.English, [2024]);

      expect(matches).toContainEqual(
        expect.objectContaining({
          id: DS_POP,
          dimension: 'Year',
          value: '2024',
          year: 2024,
          yearLong: true,
          firstPublishedAt: expect.any(Date)
        })
      );
    });

    it('finds nothing for a year no dataset has', async () => {
      expect(await PublishedDatasetRepository.yearMatches(Locale.English, [2022])).toEqual([]);
    });

    it('finds the first period of the year in monthly data', async () => {
      const matches = await PublishedDatasetRepository.yearMatches(Locale.English, [2024]);

      expect(matches).toContainEqual(
        expect.objectContaining({
          id: DS_PRICES,
          dimension: 'Month',
          value: 'January 2024',
          year: 2024,
          yearLong: false
        })
      );
    });

    it('gives the newest dataset first', async () => {
      const matches = await PublishedDatasetRepository.yearMatches(Locale.English, [2024]);

      expect(matches.map((m) => m.id)).toEqual([DS_POP, DS_PRICES]);
    });
  });

  describe('findDimensionMatches', () => {
    let savedSearchConfig: typeof config.search;

    beforeAll(() => {
      savedSearchConfig = { ...config.search };
      config.search.places = true;
    });

    afterAll(() => {
      Object.assign(config.search, savedSearchConfig);
    });

    // the ranking a search for the rest's words would give
    const keywordRank = () =>
      jest.fn((text: string) => keywordSearch(Locale.EnglishGb, text).then((search) => search.rank()));
    const reasons = (parts: Map<string, { dimension: string; value: string }[]>, id: string): string[] | undefined =>
      parts.get(id)?.map((m) => `${m.dimension}: ${m.value}`);
    const find = (keywords: string, rank = keywordRank(), shown = new Set<string>()) =>
      findDimensionMatches(Locale.EnglishGb, keywords, rank, shown);

    it('matches a filter value and a place, with nothing left over', async () => {
      const { ids, parts } = await find('asthma Cardiff and Vale');

      expect(ids).toContain(DS_ASTHMA);
      expect(reasons(parts, DS_ASTHMA)).toEqual([
        'Register: Asthma',
        'Health board: Cardiff and Vale University Health Board'
      ]);
    });

    it('matches what is left over by words, with a place and a year', async () => {
      const rank = keywordRank();
      const { ids, parts } = await find('population Wrexham 2024', rank);

      expect(ids).toEqual([DS_POP]);
      expect(rank).toHaveBeenCalledWith('population');
      expect(reasons(parts, DS_POP)).toEqual(['Area: Wrexham', 'Year: 2024']);
    });

    it('matches a year in an ordinary filter written the same way', async () => {
      const academic = await find('pupils 2019-20');
      expect(academic.ids).toEqual([DS_PUPILS]);
      expect(reasons(academic.parts, DS_PUPILS)).toEqual(['Year: 2019-20']);

      const calendar = await find('pupils 2018');
      expect(calendar.ids).toEqual([DS_PUPILS]);
      expect(reasons(calendar.parts, DS_PUPILS)).toEqual(['Year: 2018']);
    });

    it('does not take a year for part of a value', async () => {
      const { ids, parts } = await find('households 2024');

      expect(ids).not.toContain(DS_HOUSEHOLDS);
      expect(parts.has(DS_HOUSEHOLDS)).toBe(false);
    });

    it('matches a whole value that starts with a year as a value, not a year', async () => {
      const { ids, parts } = await find('households 2024 or more');

      expect(ids).toEqual([DS_HOUSEHOLDS]);
      expect(reasons(parts, DS_HOUSEHOLDS)).toEqual(['Size: 2024 or more']);
    });

    it('does not count two values from the same filter', async () => {
      const { ids, parts } = await find('asthma diabetes');

      expect(ids).not.toContain(DS_ASTHMA);
      expect(reasons(parts, DS_ASTHMA)).toEqual(['Register: Asthma']);
    });

    it('does not match when what is left over asks for either of two words', async () => {
      // a search for the rest would read "or" as either word, so it is not tried, even if it would find the dataset
      const rank = jest.fn().mockResolvedValue([DS_ASTHMA]);
      const { ids } = await find('asthma or diabetes', rank);

      expect(ids).toEqual([]);
      expect(rank).not.toHaveBeenCalled();
    });

    it('matches a year by the first period in it when a filter has no year-long periods', async () => {
      const { ids, parts } = await find('house prices 2024');

      expect(ids).toEqual([DS_PRICES]);
      expect(reasons(parts, DS_PRICES)).toEqual(['Month: January 2024']);
    });

    it('uses no places with the place rule off', async () => {
      config.search.places = false;
      try {
        const { ids } = await find('asthma Cardiff and Vale');
        expect(ids).not.toContain(DS_ASTHMA);
      } finally {
        config.search.places = true;
      }
    });

    it('takes no part from a filter with more than 100 values', async () => {
      const { ids, parts } = await find('pupils Ysgol Gymraeg 2019-20');

      expect(ids).not.toContain(DS_PUPILS);
      expect(reasons(parts, DS_PUPILS)).toEqual(['Year: 2019-20']);
    });

    it('leaves a single filter value alone', async () => {
      const rank = keywordRank();
      const { ids, parts } = await find('asthma', rank);

      expect(ids).toEqual([]);
      expect(rank).not.toHaveBeenCalled();
      expect(reasons(parts, DS_ASTHMA)).toEqual(['Register: Asthma']);
    });

    it('gives the parts of a dataset in shown, but not its id', async () => {
      const rank = keywordRank();
      const { ids, parts } = await find('population Wrexham 2024', rank, new Set([DS_POP]));

      expect(ids).not.toContain(DS_POP);
      expect(rank).not.toHaveBeenCalledWith('population');
      expect(reasons(parts, DS_POP)).toEqual(['Area: Wrexham', 'Year: 2024']);
    });

    // made-up rows come newest first, as the queries give them, unless a test says when they were published
    const published = (daysAgo: number): Date => new Date(Date.now() - daysAgo * ONE_DAY_MS);
    const valueRow = (id: string, text: string, firstPublishedAt = published(1)): WholeValueMatch => ({
      id,
      dimension: text,
      column: text,
      reference: text,
      value: text,
      text,
      firstPublishedAt
    });

    it('takes one year for a dataset, even when ordinary filters have both years searched', async () => {
      const rows = [
        { ...valueRow('two-years', '2018'), column: 'calendar' },
        { ...valueRow('two-years', '2019 20'), column: 'academic' }
      ];
      const spy = jest.spyOn(PublishedDatasetRepository, 'wholeValueMatches').mockResolvedValueOnce(rows);
      try {
        const { parts } = await find('pupils 2018 2019-20', jest.fn().mockResolvedValue([]));
        expect(parts.get('two-years')?.map((m) => m.column)).toEqual(['academic']);
      } finally {
        spy.mockRestore();
      }
    });

    it('orders new matches by their rest, then the newest first', async () => {
      // newest first, as the value query gives them
      const rows = [
        valueRow('second-in-rest', 'alpha', published(1)),
        valueRow('first-in-rest', 'charlie', published(2)),
        valueRow('nothing-left', 'alpha', published(3)),
        valueRow('nothing-left', 'bravo', published(3)),
        valueRow('nothing-left', 'charlie', published(3)),
        valueRow('not-in-rest', 'bravo', published(4))
      ];
      const spy = jest.spyOn(PublishedDatasetRepository, 'wholeValueMatches').mockResolvedValueOnce(rows);
      const rankings = new Map([
        ['bravo charlie', ['other', 'second-in-rest']],
        ['alpha bravo', ['first-in-rest']],
        ['alpha charlie', ['other']]
      ]);
      const rank = jest.fn(async (text: string) => rankings.get(text) ?? []);
      try {
        const { ids } = await find('alpha bravo charlie', rank);
        expect(ids).toEqual(['first-in-rest', 'nothing-left', 'second-in-rest']);
      } finally {
        spy.mockRestore();
      }
    });

    it('puts a newer dataset found by year before an older one found by value, at the same place in their rests', async () => {
      const values = jest
        .spyOn(PublishedDatasetRepository, 'wholeValueMatches')
        .mockResolvedValueOnce([valueRow('older', 'alpha', published(5))]);
      const yearRow: YearMatch = {
        id: 'newer',
        dimension: 'Year',
        column: 'year',
        reference: '2024',
        value: '2024',
        year: 2024,
        yearLong: true,
        firstPublishedAt: published(1)
      };
      const years = jest.spyOn(PublishedDatasetRepository, 'yearMatches').mockResolvedValueOnce([yearRow]);
      const rankings = new Map([
        ['2024', ['older']],
        ['alpha', ['newer']]
      ]);
      try {
        const { ids } = await find(
          'alpha 2024',
          jest.fn(async (text: string) => rankings.get(text) ?? [])
        );
        expect(ids).toEqual(['newer', 'older']);
      } finally {
        values.mockRestore();
        years.mockRestore();
      }
    });

    it('tries at most MAX_RESTS different rests', async () => {
      // seven different rests, the last shared by two datasets
      const words = ['alpha', 'bravo', 'charlie', 'delta', 'echo', 'foxtrot', 'golf'];
      const rows = [...words.map((word) => valueRow(word, word)), valueRow('golf-too', 'golf')];
      const spy = jest.spyOn(PublishedDatasetRepository, 'wholeValueMatches').mockResolvedValueOnce(rows);
      const rank = jest.fn().mockResolvedValue([]);
      try {
        await find(words.join(' '), rank);
        expect(MAX_RESTS).toBe(5);
        expect(rank).toHaveBeenCalledTimes(MAX_RESTS);
        // the rest most datasets share is tried first
        expect(rank).toHaveBeenNthCalledWith(1, 'alpha bravo charlie delta echo foxtrot');
      } finally {
        spy.mockRestore();
      }
    });
  });
});
