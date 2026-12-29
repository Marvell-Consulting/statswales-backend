import { BaseEntity, Column, Entity, PrimaryColumn } from 'typeorm';

export type ReferencePlaceRowType = 'council' | 'total';

// The standard list of places that values in published data can be matched to: the 22 Welsh local authorities and the
// Wales total. It is filled from src/resources/reference-data by a seeder.
@Entity({ name: 'reference_place' })
export class ReferencePlace extends BaseEntity {
  @PrimaryColumn({ type: 'text', primaryKeyConstraintName: 'PK_reference_place_code' })
  code: string;

  @Column({ name: 'name_en', type: 'text', nullable: false })
  nameEN: string;

  @Column({ name: 'name_cy', type: 'text', nullable: false })
  nameCY: string;

  @Column({ name: 'sort_order', type: 'int', nullable: false })
  sortOrder: number;

  @Column({ name: 'row_type', type: 'text', nullable: false })
  rowType: ReferencePlaceRowType;

  // the code the same place had in StatsWales 2
  @Column({ name: 'legacy_code', type: 'text', nullable: true })
  legacyCode: string | null;

  @Column({ name: 'valid_from', type: 'date', nullable: false })
  validFrom: string;
}
