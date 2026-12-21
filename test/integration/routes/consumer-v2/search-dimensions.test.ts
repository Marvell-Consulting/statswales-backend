import request from 'supertest';

import app from '../../../../src/app';
import { dbManager } from '../../../../src/db/database-manager';
import { initPassport } from '../../../../src/middleware/passport-auth';
import { User } from '../../../../src/entities/user/user';
import { UserGroup } from '../../../../src/entities/user/user-group';
import { UserGroupRole } from '../../../../src/entities/user/user-group-role';
import { GroupRole } from '../../../../src/enums/group-role';
import { SearchMode } from '../../../../src/enums/search-mode';
import { FilterMatch, SearchResultDTO } from '../../../../src/dtos/search-result-dto';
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
import { placeText } from '../../../../src/services/search-places';
import { keywordSearch } from '../../../../src/services/smart-search';
import { config } from '../../../../src/config';
import { logger } from '../../../../src/utils/logger';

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
const DS_UNEMP = '66666666-6666-4666-8666-666666666667';
// with DS_ASTHMA, one match of each kind for "asthma Cardiff and Vale": by its words, by place and by one filter value
const DS_CLINICS = '66666666-6666-4666-8666-666666666668';
const DS_ADMISSIONS = '66666666-6666-4666-8666-666666666669';
const DS_WARDS = '66666666-6666-4666-8666-66666666666a';
// found today by one filter value for "diabetes Cardiff and Vale", after DS_WARDS, and also matching by parts
const DS_BEDS = '66666666-6666-4666-8666-66666666666b';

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
const cardiffRows: LookupRow[] = [
  ...bilingual('W3', 'Cardiff', 'Caerdydd', 1),
  ...bilingual('W9', 'Gwład', 'Gwład', 2)
];
const wardRows: LookupRow[] = [
  ...bilingual('A1', 'Asthma ward, Cardiff and Vale', "Ward asthma, Caerdydd a'r Fro", 1),
  ...bilingual('D1', 'Diabetes ward, Cardiff and Vale', "Ward diabetes, Caerdydd a'r Fro", 2)
];
const unitRows: LookupRow[] = bilingual('D1', 'Diabetes unit, Cardiff and Vale', "Uned diabetes, Caerdydd a'r Fro", 1);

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
  'October',
  'November',
  'December'
];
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
        title: { en: 'Disease registers', cy: 'Cofrestrau clefydau' },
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
        title: { en: 'Population estimates', cy: 'Amcangyfrifon poblogaeth' },
        summary: { en: 'Estimates of the population in 2024', cy: "Amcangyfrifon o'r boblogaeth yn 2024" },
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
        factColumns: [column('AreaCode'), column('YearCode'), ...measureColumns],
        rowBuilder: (i: number): unknown[] => [i % 2 ? 'W2' : 'W1', i < 2 ? '2023' : '2024', 'count', i + 1, null],
        rowCount: 4,
        dimensions: [
          {
            factTableColumn: 'AreaCode',
            lookupTableId: 'c4c4c4c4-0000-4000-8000-000000000001',
            name: { en: 'Area', cy: 'Ardal' },
            lookupRows: areaRows
          },
          {
            factTableColumn: 'YearCode',
            type: DimensionType.DatePeriod,
            lookupTableId: 'c4c4c4c4-0000-4000-8000-000000000002',
            name: { en: 'Year', cy: 'Blwyddyn' },
            lookupRows: yearRows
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
      },
      {
        datasetId: DS_UNEMP,
        title: { en: 'Unemployment by local authority', cy: 'Diweithdra yn ôl awdurdod lleol' },
        factColumns: [column('AreaCode'), ...measureColumns],
        rowBuilder: (i: number): unknown[] => [i ? 'W9' : 'W3', 'count', 1, null],
        rowCount: 2,
        dimensions: [
          {
            factTableColumn: 'AreaCode',
            lookupTableId: 'c7c7c7c7-0000-4000-8000-000000000001',
            name: { en: 'Area', cy: 'Ardal' },
            lookupRows: cardiffRows
          }
        ],
        publishAt: new Date(Date.now() - 5 * ONE_DAY_MS)
      },
      {
        datasetId: DS_CLINICS,
        title: { en: 'Asthma clinics in Cardiff and Vale', cy: "Clinigau asthma yng Nghaerdydd a'r Fro" },
        publishAt: new Date(Date.now() - 6 * ONE_DAY_MS)
      },
      {
        datasetId: DS_ADMISSIONS,
        title: { en: 'Asthma admissions', cy: 'Derbyniadau asthma' },
        factColumns: [column('BoardCode'), ...measureColumns],
        rowBuilder: (): unknown[] => ['W1', 'count', 1, null],
        rowCount: 1,
        dimensions: [
          {
            factTableColumn: 'BoardCode',
            lookupTableId: 'c9c9c9c9-0000-4000-8000-000000000001',
            name: { en: 'Health board', cy: 'Bwrdd iechyd' },
            lookupRows: healthBoardRows
          }
        ],
        publishAt: new Date(Date.now() - 7 * ONE_DAY_MS)
      },
      {
        datasetId: DS_WARDS,
        title: { en: 'Hospital wards', cy: 'Wardiau ysbyty' },
        factColumns: [column('WardCode'), column('BoardCode'), ...measureColumns],
        rowBuilder: (i: number): unknown[] => [i ? 'D1' : 'A1', 'W1', 'count', i + 1, null],
        rowCount: 2,
        dimensions: [
          {
            factTableColumn: 'WardCode',
            lookupTableId: 'cacacaca-0000-4000-8000-000000000001',
            name: { en: 'Ward', cy: 'Ward' },
            lookupRows: wardRows
          },
          {
            factTableColumn: 'BoardCode',
            lookupTableId: 'cacacaca-0000-4000-8000-000000000002',
            name: { en: 'Health board', cy: 'Bwrdd iechyd' },
            lookupRows: healthBoardRows
          }
        ],
        publishAt: new Date(Date.now() - 8 * ONE_DAY_MS)
      },
      {
        datasetId: DS_BEDS,
        title: { en: 'Hospital beds', cy: 'Gwelyau ysbyty' },
        factColumns: [column('UnitCode'), column('RegisterCode'), column('BoardCode'), ...measureColumns],
        rowBuilder: (): unknown[] => ['D1', 'D', 'W1', 'count', 1, null],
        rowCount: 1,
        dimensions: [
          {
            factTableColumn: 'UnitCode',
            lookupTableId: 'cbcbcbcb-0000-4000-8000-000000000001',
            name: { en: 'Unit', cy: 'Uned' },
            lookupRows: unitRows
          },
          {
            factTableColumn: 'RegisterCode',
            lookupTableId: 'cbcbcbcb-0000-4000-8000-000000000002',
            name: { en: 'Register', cy: 'Cofrestr' },
            lookupRows: bilingual('D', 'Diabetes', 'Diabetes', 1)
          },
          {
            factTableColumn: 'BoardCode',
            lookupTableId: 'cbcbcbcb-0000-4000-8000-000000000003',
            name: { en: 'Health board', cy: 'Bwrdd iechyd' },
            lookupRows: healthBoardRows
          }
        ],
        publishAt: new Date(Date.now() - 10 * ONE_DAY_MS)
      }
    ];
    for (const [i, seed] of seeds.entries()) {
      const revisionId = `66666666-6666-4666-8666-aaaaaaaaaaa${(i + 1).toString(16)}`;
      await seedPublishedDataset({
        user,
        revisionId,
        dataTableId: `66666666-6666-4666-8666-bbbbbbbbbbb${(i + 1).toString(16)}`,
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

    it('returns the text searched for, when the database changes a letter that the search keeps', async () => {
      const matches = await PublishedDatasetRepository.wholeValueMatches(Locale.English, [placeText('Gwład')]);

      expect(matches).toEqual([expect.objectContaining({ id: DS_UNEMP, value: 'Gwład', text: 'gwład' })]);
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

    it('matches the same way with a joining word between the parts', async () => {
      const { ids, parts } = await find('asthma and Cardiff and Vale');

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

    it('does not take a place inside a longer place', async () => {
      // the council area Cardiff is inside the health board Cardiff and Vale, which the search names
      const { parts } = await find('unemployment Cardiff and Vale');

      expect(parts.has(DS_UNEMP)).toBe(false);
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

    it('does not match a search naming two places', async () => {
      // the second place would otherwise be left over, and a rank that finds the dataset for it would match
      const rank = jest.fn().mockResolvedValue([DS_ASTHMA]);
      const { ids } = await find('asthma Wrexham Cardiff', rank);

      expect(ids).toEqual([]);
      expect(rank).not.toHaveBeenCalled();
    });

    it('does not match a value joined to a place with or', async () => {
      // the leftover "or" is not ranked, as a search for it would read it as either of two words
      const rank = jest.fn().mockResolvedValue([DS_ASTHMA]);
      const { ids } = await find('asthma or Cardiff and Vale', rank);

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

    it('tries the rests with the fewest words first, then those most datasets share', async () => {
      // one dataset matches six words and leaves "golf"; five pairs of datasets match one word each and leave six
      const words = ['alpha', 'bravo', 'charlie', 'delta', 'echo', 'foxtrot', 'golf'];
      const rows = [
        ...words.slice(0, 5).flatMap((word) => [valueRow(`${word}-1`, word), valueRow(`${word}-2`, word)]),
        ...words.slice(0, 6).map((word) => valueRow('specific', word))
      ];
      const spy = jest.spyOn(PublishedDatasetRepository, 'wholeValueMatches').mockResolvedValueOnce(rows);
      const rank = jest.fn(async (text: string) => (text === 'golf' ? ['specific'] : []));
      try {
        const { ids } = await find(words.join(' '), rank);
        expect(ids).toEqual(['specific']);
        expect(rank).toHaveBeenCalledTimes(MAX_RESTS);
        expect(rank).toHaveBeenNthCalledWith(1, 'golf');
      } finally {
        spy.mockRestore();
      }
    });

    it('tries at most MAX_RESTS different rests', async () => {
      // seven different rests of the same length, the last shared by two datasets
      const words = ['alpha', 'bravo', 'charlie', 'delta', 'echo', 'foxtrot', 'golf'];
      const rows = [...words.map((word) => valueRow(word, word)), valueRow('golf-too', 'golf')];
      const spy = jest.spyOn(PublishedDatasetRepository, 'wholeValueMatches').mockResolvedValueOnce(rows);
      const rank = jest.fn().mockResolvedValue([]);
      try {
        await find(words.join(' '), rank);
        expect(MAX_RESTS).toBe(5);
        expect(rank).toHaveBeenCalledTimes(MAX_RESTS);
        // of rests with as many words, the one most datasets share is tried first
        expect(rank).toHaveBeenNthCalledWith(1, 'alpha bravo charlie delta echo foxtrot');
      } finally {
        spy.mockRestore();
      }
    });
  });

  describe('searching', () => {
    let savedSearchConfig: typeof config.search;

    beforeAll(async () => {
      await initPassport();
      savedSearchConfig = { ...config.search };
      config.search.filterValues = true;
      config.search.matchDetails = true;
      config.search.places = true;
      config.search.dimensions = true;
      config.search.meaning = false;
    });

    afterAll(() => {
      Object.assign(config.search, savedSearchConfig);
    });

    const search = (keywords: string, lang = 'en-GB') =>
      request(app).get('/v2/search').query({ mode: SearchMode.Smart, keywords, lang, page_size: 100 });
    const idsOf = async (keywords: string, lang?: string): Promise<string[]> =>
      (await search(keywords, lang)).body.data.map((r: SearchResultDTO) => r.id);
    const hitFor = async (keywords: string, id: string, lang?: string): Promise<SearchResultDTO> =>
      (await search(keywords, lang)).body.data.find((r: SearchResultDTO) => r.id === id);
    const reasonsOf = (hit: SearchResultDTO): string[] | undefined =>
      hit.filter_matches?.map((m: FilterMatch) => `${m.dimension}: ${m.value}`);

    it('finds a dataset by its parts, found by filter, with a reason for each part', async () => {
      const hit = (await search('asthma Cardiff and Vale')).body.data.find((r: SearchResultDTO) => r.id === DS_ASTHMA);
      expect(hit.found_by).toBe('filter');
      expect(hit.filter_matches.map((m: FilterMatch) => `${m.dimension}: ${m.value}`)).toEqual([
        'Register: Asthma',
        'Health board: Cardiff and Vale University Health Board'
      ]);
    });

    it('matches in Welsh', async () => {
      const asthma = await hitFor("asthma Caerdydd a'r Fro", DS_ASTHMA, 'cy-GB');
      expect(asthma.found_by).toBe('filter');
      expect(reasonsOf(asthma)).toEqual(['Cofrestr: Asthma', 'Bwrdd iechyd: Bwrdd Iechyd Prifysgol Caerdydd a’r Fro']);

      const population = await hitFor('poblogaeth Wrecsam 2024', DS_POP, 'cy-GB');
      expect(reasonsOf(population)).toEqual(['Ardal: Wrecsam', 'Blwyddyn: 2024']);
    });

    it('does not take a quantity for a year', async () => {
      // "2024 or more" has the year in it, but is not the year
      expect(await idsOf('households 2024')).not.toContain(DS_HOUSEHOLDS);
    });

    it('keeps every current match in its current order', async () => {
      for (const keywords of [
        'population',
        'unemployment in Cardiff',
        'asthma',
        'population Wrexham 2024',
        'diabetes Cardiff and Vale'
      ]) {
        config.search.dimensions = false;
        const before = (await search(keywords)).body.data.map((r: SearchResultDTO) => r.id);
        config.search.dimensions = true;
        const after = (await search(keywords)).body.data.map((r: SearchResultDTO) => r.id);
        expect(after.filter((id: string) => before.includes(id))).toEqual(before);
      }
    });

    it('puts new matches after the word and place matches and before the single filter value matches', async () => {
      const { body } = await search('asthma Cardiff and Vale');

      expect(body.data.map((r: SearchResultDTO) => [r.id, r.found_by])).toEqual([
        [DS_CLINICS, 'words'],
        [DS_ADMISSIONS, 'words'],
        [DS_ASTHMA, 'filter'],
        [DS_WARDS, 'filter']
      ]);
    });

    it('gives the parts of a dataset already found by its words', async () => {
      const hit = await hitFor('population estimates 2024', DS_POP);

      expect(hit.found_by).toBe('words');
      expect(reasonsOf(hit)).toContain('Year: 2024');
    });

    it('gives no parts to a dataset found by one filter value', async () => {
      // the wards have the health board as a whole value too, but not asthma
      const hit = await hitFor('asthma Cardiff and Vale', DS_WARDS);

      expect(hit.found_by).toBe('filter');
      expect(reasonsOf(hit)).toEqual(['Ward: Asthma ward, Cardiff and Vale']);

      // nor to one that also matches by parts, as it keeps its place among the filter value matches
      const beds = await hitFor('diabetes Cardiff and Vale', DS_BEDS);
      expect(beds.found_by).toBe('filter');
      expect(reasonsOf(beds)).toEqual(['Unit: Diabetes unit, Cardiff and Vale']);
    });

    it('does not search a revision the site does not show yet', async () => {
      // the scheduled dataset has Ynys Môn and 2023 too
      const { body } = await search('Ynys Môn 2023');
      const ids = body.data.map((r: SearchResultDTO) => r.id);

      expect(ids).toContain(DS_POP);
      expect(ids).not.toContain(DS_SCHEDULED);
      expect(body.count).toBe(ids.length);
    });

    it('matches nothing new with the setting off', async () => {
      config.search.dimensions = false;
      try {
        expect(await idsOf('asthma Cardiff and Vale')).not.toContain(DS_ASTHMA);
        expect(reasonsOf(await hitFor('population estimates 2024', DS_POP))).toEqual([]);
      } finally {
        config.search.dimensions = true;
      }
    });

    it('matches nothing new with filter value search off, as it uses the copies of the values', async () => {
      config.search.filterValues = false;
      try {
        expect(await idsOf('asthma Cardiff and Vale')).not.toContain(DS_ASTHMA);
      } finally {
        config.search.filterValues = true;
      }
    });

    it('returns the other matches if matching by parts fails', async () => {
      const values = jest
        .spyOn(PublishedDatasetRepository, 'wholeValueMatches')
        .mockRejectedValueOnce(new Error('connection lost'));
      // silenced, so the expected error and its stack don't print
      const logged = jest.spyOn(logger, 'error').mockImplementation(() => undefined);
      try {
        const res = await search('population estimates 2024');
        expect(res.status).toBe(200);
        const hit = res.body.data.find((r: SearchResultDTO) => r.id === DS_POP);
        expect(hit.found_by).toBe('words');
        expect(hit.filter_matches).toEqual([]);
        expect(logged).toHaveBeenCalledWith(
          expect.any(Error),
          'smart search: dimension matching failed, returning the other matches'
        );
      } finally {
        values.mockRestore();
        logged.mockRestore();
      }
    });
  });
});
