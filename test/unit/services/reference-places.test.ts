import { rmSync } from 'node:fs';
import path from 'node:path';

import {
  MAPPING_FILE,
  PLACES_FILE,
  readReferenceData,
  ReferenceData,
  ReferencePlaceMappingRow
} from '../../../src/services/reference-places';
import { copyReferenceData, removeReferenceDataCopies, replaceLine } from '../../helpers/reference-data-files';

const DATASET_1_TO_22 = '81346d4c-3fb7-4cc1-ab17-f20be07c9b89';

const CARDIFF_PLACE = '22,W06000015,Cardiff,Caerdydd,council,552,2009-01-01';
const CARDIFF_MAPPING = '552,Cardiff,W06000015,legacy 512-552,code and label,high,';
const CARDIFF_PAIR = '552,Cardiff,W06000015,legacy 512-552,code and label,high,';

describe('local authority reference data', () => {
  let data: ReferenceData;

  beforeAll(async () => {
    data = await readReferenceData();
  });

  afterAll(removeReferenceDataCopies);

  const unscoped = (code: string, label: string): ReferencePlaceMappingRow | undefined =>
    data.mappings.find((m) => m.sourceCode === code && m.sourceLabelEN === label && m.onlyForDataset === null);

  it('has 22 councils and one total, each named in both languages', () => {
    expect(data.places.filter((p) => p.rowType === 'council')).toHaveLength(22);
    expect(data.places.filter((p) => p.rowType === 'total').map((p) => p.nameEN)).toEqual(['Wales']);
    for (const place of data.places) {
      expect(place.nameEN).not.toBe('');
      expect(place.nameCY).not.toBe('');
    }
  });

  it('orders the councils from Isle of Anglesey to Cardiff', () => {
    const councils = data.places.filter((p) => p.rowType === 'council').sort((a, b) => a.sortOrder - b.sortOrder);
    expect(councils[0].nameEN).toBe('Isle of Anglesey');
    expect(councils[councils.length - 1].nameEN).toBe('Cardiff');
  });

  it('has 139 mapping rows, none repeated within a scope, all pointing to a listed code', () => {
    const codes = new Set(data.places.map((p) => p.code));
    const keys = new Set(data.mappings.map((m) => `${m.sourceCode}|${m.sourceLabelEN}|${m.onlyForDataset}`));

    expect(data.mappings).toHaveLength(139);
    expect(keys.size).toBe(139);
    expect(data.mappings.filter((m) => !codes.has(m.standardCode))).toEqual([]);
  });

  it.each([
    ['552', 'Cardiff', 'W06000015'],
    ['681', 'Cardiff', 'W06000015'],
    ['W06000015', 'W06000015', 'W06000015'],
    ['538', 'The Vale Of Glamorgan', 'W06000014'],
    ['W06000004', 'Denbigshire', 'W06000004'],
    ['Rhondda, Cynon, Taff', 'Rhondda, Cynon, Taff', 'W06000016']
  ])('maps %s "%s" to %s', (code, label, expected) => {
    expect(unscoped(code, label)?.standardCode).toBe(expected);
  });

  it.each([
    ['W06000014', 'Cardiff and Vale'],
    ['7A7', 'Powys']
  ])('has no mapping for %s "%s"', (code, label) => {
    expect(data.mappings.filter((m) => m.sourceCode === code && m.sourceLabelEN === label)).toEqual([]);
  });

  it('keeps every "1 to 22" row, and no other, to the one dataset that uses those codes', () => {
    const oneTo22 = data.mappings.filter((m) => m.codeFamily === '1 to 22');
    expect(oneTo22).toHaveLength(22);
    expect(oneTo22.every((m) => m.onlyForDataset === DATASET_1_TO_22)).toBe(true);
    expect(data.mappings.filter((m) => m.codeFamily !== '1 to 22' && m.onlyForDataset !== null)).toEqual([]);
  });

  it('reads a missing legacy code as null', async () => {
    const dir = copyReferenceData({
      places: replaceLine(CARDIFF_PLACE, '22,W06000015,Cardiff,Caerdydd,council,,2009-01-01')
    });
    const { places } = await readReferenceData(dir);
    expect(places.find((p) => p.code === 'W06000015')?.legacyCode).toBeNull();
  });

  it('reads optional values that hold only spaces as null', async () => {
    const dir = copyReferenceData({
      places: replaceLine(CARDIFF_PLACE, '22,W06000015,Cardiff,Caerdydd,council,  ,2009-01-01'),
      mappings: replaceLine(CARDIFF_MAPPING, `${CARDIFF_MAPPING}  `)
    });
    const { places, mappings } = await readReferenceData(dir);
    expect(places.find((p) => p.code === 'W06000015')?.legacyCode).toBeNull();
    expect(mappings.find((m) => m.sourceCode === '552' && m.sourceLabelEN === 'Cardiff')?.onlyForDataset).toBeNull();
  });

  describe('rejects a malformed file', () => {
    it.each([
      ['a missing column', replaceLine(CARDIFF_PLACE, '22,W06000015,Cardiff,Caerdydd,council,552'), /line 24/],
      ['an extra value', replaceLine(CARDIFF_PLACE, `${CARDIFF_PLACE},extra`), /line 24/],
      [
        'a missing name',
        replaceLine(CARDIFF_PLACE, '22,W06000015,Cardiff,,council,552,2009-01-01'),
        /line 24: name_cy is empty/
      ],
      [
        'an unknown row type',
        replaceLine(CARDIFF_PLACE, '22,W06000015,Cardiff,Caerdydd,region,552,2009-01-01'),
        /line 24: row_type/
      ],
      [
        'a sort order that is not a whole number',
        replaceLine(CARDIFF_PLACE, '2.5,W06000015,Cardiff,Caerdydd,council,552,2009-01-01'),
        /line 24: sort_order/
      ],
      [
        'a date that is not ISO',
        replaceLine(CARDIFF_PLACE, '22,W06000015,Cardiff,Caerdydd,council,552,01/01/2009'),
        /line 24: valid_from/
      ],
      [
        'a date that does not exist',
        replaceLine(CARDIFF_PLACE, '22,W06000015,Cardiff,Caerdydd,council,552,2009-02-30'),
        /line 24: valid_from/
      ],
      [
        'a repeated code',
        (lines: string[]) => [...lines, CARDIFF_PLACE],
        /line 25: code W06000015 is listed more than once/
      ]
    ])('for places: %s', async (_name, places, message) => {
      const dir = copyReferenceData({ places });
      await expect(readReferenceData(dir)).rejects.toThrow(message);
    });

    it.each([
      [
        'an unknown standard code',
        replaceLine(CARDIFF_PAIR, '552,Cardiff,W06000099,legacy 512-552,code and label,high,'),
        /standard_code W06000099 is not in local-authorities\.csv/
      ],
      [
        'a repeated pair',
        (lines: string[]) => [...lines, CARDIFF_PAIR],
        /line 141: 552 "Cardiff" is mapped more than once/
      ],
      ['a dataset that is not a UUID', replaceLine(CARDIFF_PAIR, `${CARDIFF_PAIR}not-a-uuid`), /only_for_dataset/],
      [
        'an empty label',
        replaceLine(CARDIFF_PAIR, '552,,W06000015,legacy 512-552,code and label,high,'),
        /source_label_en is empty/
      ],
      [
        'a header without a needed column',
        (lines: string[]) => [lines[0].replace('confidence', 'certainty'), ...lines.slice(1)],
        /columns/
      ],
      ['only a header', (lines: string[]) => lines.slice(0, 1), /has no rows/]
    ])('for the mapping: %s', async (_name, mappings, message) => {
      const dir = copyReferenceData({ mappings });
      await expect(readReferenceData(dir)).rejects.toThrow(message);
    });

    it.each([PLACES_FILE, MAPPING_FILE])('that is missing: %s', async (file) => {
      const dir = copyReferenceData();
      rmSync(path.join(dir, file));
      await expect(readReferenceData(dir)).rejects.toThrow(file);
    });
  });
});
