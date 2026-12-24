import { buildReport, formatReport, ReportValue } from '../../../src/services/local-authority-report';
import { readReferenceData, ReferenceData } from '../../../src/services/reference-places';

const DATASET = 'def0a3ee-ce00-4bad-887f-3c78b2876969';

describe('the local authority report', () => {
  let data: ReferenceData;
  let councils: { code: string; name: string }[];

  beforeAll(async () => {
    data = await readReferenceData();
    councils = data.places.filter((p) => p.rowType === 'council').map((p) => ({ code: p.code, name: p.nameEN }));
  });

  // the values of a column as the table holds them: [reference, description, stored standard code]
  const column = (name: string, values: [string, string, string | null][]): ReportValue[] =>
    values.map(([reference, description, standardCode]) => ({
      datasetId: DATASET,
      column: name,
      reference,
      description,
      standardCode
    }));

  const councilValues = (count: number): [string, string, string | null][] =>
    councils.slice(0, count).map(({ code, name }) => [code, name, code]);

  const padding = (count: number): [string, string, null][] =>
    Array.from({ length: count }, (_, i) => [`other-${i}`, `Other ${i}`, null]);

  const report = (values: ReportValue[]) => buildReport(values, data.mappings, new Set(councils.map((c) => c.code)));

  const summary = (columns: ReturnType<typeof report>['lists']) =>
    columns.map(({ column: name, status, councils: count }) => `${name} ${status} ${count}`);

  it('counts the lists that hold all 22 councils and those that hold some', () => {
    const result = report([...column('All', councilValues(22)), ...column('Some', councilValues(19))]);

    expect(summary(result.lists)).toEqual(['All full 22', 'Some partial 19']);
    expect(result.otherColumns).toEqual([]);
    expect(result.blankedByChance).toEqual([]);
  });

  it('repeats the disagreement check, and names the rows that disagree', () => {
    const result = report(
      column('Board', [['W06000014', 'Cardiff and Vale', null], ['W06000023', 'Powys', null], ...padding(20)])
    );

    expect(summary(result.lists)).toEqual(['Board blanked 0']);
    expect(result.lists[0].disagreeing).toEqual([{ reference: 'W06000014', description: 'Cardiff and Vale' }]);
  });

  it('keeps a blanked column that holds no council codes apart from the lists', () => {
    // 552 is a council code in the mapping, but here it numbers something else
    const result = report(column('Treatment', [['552', 'Obstetrics', null], ...padding(20)]));

    expect(result.lists).toEqual([]);
    expect(result.otherColumns).toEqual([]);
    expect(summary(result.blankedByChance)).toEqual(['Treatment blanked 0']);
  });

  it('leaves out a column that has nothing to do with councils', () => {
    const result = report(column('Sex', [['m', 'Male', null]]));

    expect(result).toEqual({ lists: [], otherColumns: [], blankedByChance: [] });
  });

  it.each([
    [14, 'otherColumns'],
    [15, 'lists'],
    [40, 'lists'],
    [41, 'otherColumns']
  ] as const)('treats a column of %i values as one of the %s', (values, group) => {
    const result = report(column('Area', [...councilValues(10), ...padding(values - 10)]));

    expect(result[group]).toHaveLength(1);
  });

  it('says when the stored codes are not what the mapping gives now', () => {
    const [[reference, description]] = councilValues(1);
    const notFilledIn = column('New', [[reference, description, null], ...councilValues(22).slice(1)]);
    const notBlanked = column('Old', [
      ['W06000014', 'Cardiff and Vale', null],
      ['W06000023', 'Powys', 'W06000023']
    ]);

    const result = report([...notFilledIn, ...notBlanked]);

    expect(result.lists[0]).toMatchObject({ column: 'New', status: 'stale' });
    expect(result.otherColumns[0]).toMatchObject({ column: 'Old', status: 'stale' });
  });

  it('prints the totals, each list, and the disagreeing rows', () => {
    const text = formatReport(
      report([
        ...column('All', councilValues(22)),
        ...column('Some', councilValues(19)),
        ...column('Board', [
          ['W06000014', 'Cardiff and Vale', null],
          ['W06000023', 'Powys', null]
        ]),
        ...column('Treatment', [['552', 'Obstetrics', null]])
      ]),
      { shown: 3, copied: 2 }
    );

    expect(text).toContain('2 of the 3 revisions the site shows have copied filter values');
    expect(text).toContain(
      [
        'Council lists (hold council codes, 15 to 40 values): 2',
        '  maps cleanly, all 22 councils: 1',
        '  maps some councils only: 1',
        '  does not map, blanked by the disagreement check: 0',
        '  not up to date: 0'
      ].join('\n')
    );
    expect(text).toContain(
      [
        'Other columns holding council codes (fewer than 15 values or more than 40): 1',
        '  maps cleanly, all 22 councils: 0',
        '  maps some councils only: 0',
        '  does not map, blanked by the disagreement check: 1'
      ].join('\n')
    );
    expect(text).toContain(`${DATASET} All: maps cleanly`);
    expect(text).toContain(`${DATASET} Some: maps 19 of 22 councils`);
    expect(text).toContain(`${DATASET} Board: does not map, blanked\n    W06000014 "Cardiff and Vale"`);
    expect(text).toContain(
      `Columns blanked that hold no council codes, not counted above: 1\n${DATASET} Treatment: does not map, blanked\n    552 "Obstetrics"`
    );
    expect(text).not.toContain('search:backfill-filter-values');
  });

  it('says to run the backfill when anything is out of date or not copied', () => {
    const [[reference, description]] = councilValues(1);

    expect(formatReport(report(column('New', [[reference, description, null]])), { shown: 1, copied: 1 })).toContain(
      'search:backfill-filter-values'
    );
    expect(formatReport(report([]), { shown: 1, copied: 0 })).toContain('search:backfill-filter-values');
  });
});
