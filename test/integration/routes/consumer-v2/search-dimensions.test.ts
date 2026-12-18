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
import { PublishedDatasetRepository } from '../../../../src/repositories/published-dataset';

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
        expect.objectContaining({ id: DS_ASTHMA, dimension: 'Register', value: 'Asthma', text: 'asthma' })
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
        expect.objectContaining({ id: DS_POP, dimension: 'Year', value: '2024', year: 2024, yearLong: true })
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
});
