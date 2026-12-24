// Works out which standard place, such as a Welsh local authority, the codes in published data stand for, from the
// pairs of code and English label in reference_place_mapping. A code alone isn't enough, as the same code can mean
// different things in different datasets, so the label has to agree with it.

import { Locale } from '../enums/locale';
import { ReferencePlaceMapping } from '../entities/reference/reference-place-mapping';

export type PlacePair = Pick<ReferencePlaceMapping, 'sourceCode' | 'sourceLabelEN' | 'onlyForDataset' | 'standardCode'>;

// The codes that stand for a place in one dataset, each with the labels it is known by and the place for each label
export type PlaceLookup = Map<string, Map<string, string>>;

export interface CodedValue {
  reference: string;
  description: string;
}

export interface ColumnMatch<Value extends CodedValue> {
  // the values whose code is known, but not with their label
  disagreeing: Value[];
  // the standard code of each reference that has one, and none at all if any value disagrees
  standardCodes: Map<string, string>;
}

// The pairs that count in a dataset: those for every dataset, and those for this one only. A pair for another dataset
// must not make its code known here, as codes such as 1 to 22 usually mean something else.
export const placeLookup = (pairs: PlacePair[], datasetId: string): PlaceLookup => {
  const lookup: PlaceLookup = new Map();
  for (const pair of pairs) {
    if (pair.onlyForDataset && pair.onlyForDataset !== datasetId) continue;
    const code = pair.sourceCode.trim();
    const labels = lookup.get(code) ?? new Map<string, string>();
    lookup.set(code, labels.set(pair.sourceLabelEN.trim(), pair.standardCode));
  }
  return lookup;
};

// Matches the English values of one column. A known code with a label it isn't known by suggests the column's codes
// mean something else, such as health boards numbered as councils are, and one of those can still have a label that
// agrees by chance. So nothing in such a column is matched.
export const matchColumn = <Value extends CodedValue>(english: Value[], lookup: PlaceLookup): ColumnMatch<Value> => {
  const disagreeing: Value[] = [];
  const standardCodes = new Map<string, string>();

  for (const value of english) {
    const labels = lookup.get(value.reference.trim());
    if (!labels) continue;
    const standardCode = labels.get(value.description.trim());
    if (standardCode) standardCodes.set(value.reference, standardCode);
    else disagreeing.push(value);
  }

  return { disagreeing, standardCodes: disagreeing.length ? new Map() : standardCodes };
};

// Adds its standard code, or null, to each row of a revision's filter values. Columns are matched one at a time, from
// their English rows, as the mapping has English labels only. A Welsh row takes the code of the English row with the
// same column and reference.
export const addStandardCodes = <Row extends CodedValue & { language: string; fact_table_column: string }>(
  rows: Row[],
  pairs: PlacePair[],
  datasetId: string
): (Row & { standard_code: string | null })[] => {
  const lookup = placeLookup(pairs, datasetId);
  const english = new Map<string, Row[]>();
  for (const row of rows.filter((r) => r.language === Locale.EnglishGb)) {
    const column = english.get(row.fact_table_column) ?? [];
    column.push(row);
    english.set(row.fact_table_column, column);
  }
  const codes = new Map([...english].map(([column, values]) => [column, matchColumn(values, lookup).standardCodes]));

  return rows.map((row) => ({
    ...row,
    standard_code: codes.get(row.fact_table_column)?.get(row.reference) ?? null
  }));
};
