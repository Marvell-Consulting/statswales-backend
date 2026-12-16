import { DimensionType } from '../../../src/enums/dimension-type';
import { FilterTable } from '../../../src/interfaces/filter-table';
import { columnsToIndex, valuesToIndex } from '../../../src/services/search-filter-values';

describe('columnsToIndex', () => {
  it('keeps the measure and the dimensions people search for, and leaves out geography, dates and notes', () => {
    const columns = columnsToIndex(
      [
        { factTableColumn: 'Condition', type: DimensionType.LookupTable },
        { factTableColumn: 'Area', type: DimensionType.Geography },
        { factTableColumn: 'Year', type: DimensionType.DatePeriod },
        { factTableColumn: 'Month', type: DimensionType.Date },
        { factTableColumn: 'Notes', type: DimensionType.NoteCodes },
        { factTableColumn: 'Sex', type: DimensionType.Text }
      ],
      'Measure'
    );

    expect([...columns].sort()).toEqual(['Condition', 'Measure', 'Sex']);
  });

  it('works for a dataset with no measure', () => {
    expect([...columnsToIndex([{ factTableColumn: 'Condition', type: DimensionType.LookupTable }])]).toEqual([
      'Condition'
    ]);
  });
});

describe('valuesToIndex', () => {
  const condition: FilterTable = {
    columnName: 'Condition',
    factTableColumn: 'ConditionCode',
    values: [
      {
        reference: 'RESP',
        description: 'Respiratory conditions',
        children: [
          { reference: 'AST', description: 'Asthma' },
          { reference: 'COPD', description: 'Chronic obstructive pulmonary disease' }
        ]
      },
      { reference: 'DIAB', description: 'Diabetes' }
    ]
  };

  it('gives every value of each column it is asked for, with the children of a value, in the given language', () => {
    const rows = valuesToIndex('en-GB', [condition], new Set(['ConditionCode']));

    expect(rows).toEqual([
      {
        language: 'en-GB',
        fact_table_column: 'ConditionCode',
        dimension_name: 'Condition',
        reference: 'RESP',
        description: 'Respiratory conditions'
      },
      {
        language: 'en-GB',
        fact_table_column: 'ConditionCode',
        dimension_name: 'Condition',
        reference: 'AST',
        description: 'Asthma'
      },
      {
        language: 'en-GB',
        fact_table_column: 'ConditionCode',
        dimension_name: 'Condition',
        reference: 'COPD',
        description: 'Chronic obstructive pulmonary disease'
      },
      {
        language: 'en-GB',
        fact_table_column: 'ConditionCode',
        dimension_name: 'Condition',
        reference: 'DIAB',
        description: 'Diabetes'
      }
    ]);
  });

  it('leaves out the columns it is not asked for', () => {
    const area: FilterTable = {
      columnName: 'Area',
      factTableColumn: 'AreaCode',
      values: [{ reference: 'W06000001', description: 'Isle of Anglesey' }]
    };

    const rows = valuesToIndex('en-GB', [condition, area], new Set(['ConditionCode']));

    expect(rows.map((r) => r.fact_table_column)).not.toContain('AreaCode');
  });

  it('leaves out a filter with more than 100 values, and values with no description', () => {
    const large: FilterTable = {
      columnName: 'School',
      factTableColumn: 'SchoolCode',
      values: Array.from({ length: 101 }, (_, i) => ({ reference: `S${i}`, description: `School ${i}` }))
    };
    const blank: FilterTable = {
      columnName: 'Group',
      factTableColumn: 'GroupCode',
      values: [
        { reference: 'G1', description: '  ' },
        { reference: 'G2', description: 'Adults' }
      ]
    };

    const rows = valuesToIndex('cy-GB', [large, blank], new Set(['SchoolCode', 'GroupCode']));

    expect(rows.map((r) => r.reference)).toEqual(['G2']);
  });

  it('keeps a filter with exactly 100 values', () => {
    const hundred: FilterTable = {
      columnName: 'School',
      factTableColumn: 'SchoolCode',
      values: Array.from({ length: 100 }, (_, i) => ({ reference: `S${i}`, description: `School ${i}` }))
    };

    expect(valuesToIndex('en-GB', [hundred], new Set(['SchoolCode']))).toHaveLength(100);
  });
});
