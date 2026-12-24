import { addStandardCodes, matchColumn, placeLookup } from '../../../src/services/place-matching';
import { readReferenceData, ReferencePlaceMappingRow } from '../../../src/services/reference-places';

const SCOPED_DATASET = '81346d4c-3fb7-4cc1-ab17-f20be07c9b89';
const ANY_DATASET = 'def0a3ee-ce00-4bad-887f-3c78b2876969';

type Value = [reference: string, description: string];

const rows = (column: string, language: string, values: Value[]) =>
  values.map(([reference, description]) => ({ language, fact_table_column: column, reference, description }));

describe('matching published codes to the standard places', () => {
  let mapping: ReferencePlaceMappingRow[];

  // the shipped mapping, so the cases here are what published data will get
  beforeAll(async () => {
    mapping = (await readReferenceData()).mappings;
  });

  const codesFor = (values: Value[], datasetId = ANY_DATASET) =>
    addStandardCodes(rows('Area', 'en-GB', values), mapping, datasetId).map((row) => row.standard_code);

  it.each([
    ['552', 'Cardiff', 'W06000015'],
    ['681', 'Cardiff', 'W06000015'],
    ['W06000015', 'W06000015', 'W06000015'],
    ['538', 'The Vale Of Glamorgan', 'W06000014'],
    ['W06000014', 'Cardiff and Vale', null],
    ['7A7', 'Powys', null],
    ['12', 'Bridgend', null]
  ])('gives %s "%s" the standard code %s', (code, label, expected) => {
    expect(codesFor([[code, label]])).toEqual([expected]);
  });

  it('blanks the whole column when a code is known but not with its label', () => {
    expect(
      codesFor([
        ['W06000015', 'Cardiff'],
        ['W06000014', 'Cardiff and Vale']
      ])
    ).toEqual([null, null]);
  });

  it('gives no row a code when health boards are under council codes, even the one that shares a name', () => {
    expect(
      codesFor([
        ['W06000001', 'Betsi Cadwaladr University Health Board'],
        ['W06000008', 'Hywel Dda University Health Board'],
        ['W06000011', 'Swansea Bay University Health Board'],
        ['W06000015', 'Cardiff and Vale University Health Board'],
        ['W06000016', 'Cwm Taf Morgannwg University Health Board'],
        ['W06000020', 'Aneurin Bevan University Health Board'],
        ['W06000023', 'Powys']
      ])
    ).toEqual(Array(7).fill(null));
  });

  it('does not blank a column for a code it does not know', () => {
    expect(
      codesFor([
        ['7A7', 'Powys'],
        ['W06000023', 'Powys']
      ])
    ).toEqual([null, 'W06000023']);
  });

  it('uses the pairs of one dataset in that dataset only', () => {
    expect(codesFor([['12', 'Bridgend']], SCOPED_DATASET)).toEqual(['W06000013']);
    expect(codesFor([['12', 'Bridgend']])).toEqual([null]);
  });

  it('does not let the pairs of one dataset make the codes of another known', () => {
    // 1 to 22 are council codes in one dataset, and ordinary codes elsewhere
    expect(
      codesFor([
        ['12', 'Twelve years old'],
        ['552', 'Cardiff']
      ])
    ).toEqual([null, 'W06000015']);
    expect(
      codesFor(
        [
          ['12', 'Twelve years old'],
          ['552', 'Cardiff']
        ],
        SCOPED_DATASET
      )
    ).toEqual([null, null]);
  });

  it('matches codes and labels with stray spaces, and leaves the values as they were', () => {
    const [row] = addStandardCodes(rows('Area', 'en-GB', [[' 552 ', ' Cardiff  ']]), mapping, ANY_DATASET);

    expect(row).toEqual({
      language: 'en-GB',
      fact_table_column: 'Area',
      reference: ' 552 ',
      description: ' Cardiff  ',
      standard_code: 'W06000015'
    });
  });

  it('gives a Welsh row the code of the English row with the same column and reference', () => {
    const coded = addStandardCodes(
      [...rows('Area', 'cy-GB', [['512', 'Sir Ynys Môn']]), ...rows('Area', 'en-GB', [['512', 'Isle of Anglesey']])],
      mapping,
      ANY_DATASET
    );

    expect(coded.map((row) => row.standard_code)).toEqual(['W06000001', 'W06000001']);
  });

  it('gives a Welsh row no code when its column is blanked, or has no English row for it', () => {
    const coded = addStandardCodes(
      [
        ...rows('Area', 'en-GB', [
          ['552', 'Cardiff'],
          ['550', 'Somewhere else']
        ]),
        ...rows('Area', 'cy-GB', [['552', 'Caerdydd']]),
        ...rows('Other', 'cy-GB', [['512', 'Sir Ynys Môn']])
      ],
      mapping,
      ANY_DATASET
    );

    expect(coded.map((row) => row.standard_code)).toEqual([null, null, null, null]);
  });

  it('checks each column on its own', () => {
    const coded = addStandardCodes(
      [
        ...rows('Board', 'en-GB', [['W06000014', 'Cardiff and Vale']]),
        ...rows('Area', 'en-GB', [
          ['W06000014', 'The Vale of Glamorgan'],
          ['552', 'Cardiff']
        ])
      ],
      mapping,
      ANY_DATASET
    );

    expect(coded.map((row) => row.standard_code)).toEqual([null, 'W06000014', 'W06000015']);
  });

  it('gives no codes when there is no mapping', () => {
    expect(addStandardCodes(rows('Area', 'en-GB', [['552', 'Cardiff']]), [], ANY_DATASET)[0].standard_code).toBeNull();
  });

  it('says which rows of a column disagree', () => {
    const column = matchColumn(
      [
        { reference: '552', description: 'Cardiff' },
        { reference: 'W06000014', description: 'Cardiff and Vale' }
      ],
      placeLookup(mapping, ANY_DATASET)
    );

    expect(column.disagreeing).toEqual([{ reference: 'W06000014', description: 'Cardiff and Vale' }]);
    expect(column.standardCodes.size).toBe(0);
  });
});
