import { BaseEntity, Column, Entity, JoinColumn, ManyToOne, PrimaryGeneratedColumn, Unique } from 'typeorm';

import { ReferencePlace } from './reference-place';

// A code and English label, as found in published data, and the standard place they stand for.
// The migration makes the unique constraint NULLS NOT DISTINCT, which TypeORM has no way to declare.
@Entity({ name: 'reference_place_mapping' })
@Unique('UQ_reference_place_mapping_source', ['sourceCode', 'sourceLabelEN', 'onlyForDataset'])
export class ReferencePlaceMapping extends BaseEntity {
  @PrimaryGeneratedColumn({ primaryKeyConstraintName: 'PK_reference_place_mapping_id' })
  id: number;

  @Column({ name: 'source_code', type: 'text', nullable: false })
  sourceCode: string;

  @Column({ name: 'source_label_en', type: 'text', nullable: false })
  sourceLabelEN: string;

  // Set when the pair means this place in one dataset only, and null when it does everywhere. There is no foreign key,
  // because the dataset may not exist in every environment.
  @Column({ name: 'only_for_dataset', type: 'uuid', nullable: true })
  onlyForDataset: string | null;

  @Column({ name: 'standard_code', type: 'text', nullable: false })
  standardCode: string;

  @ManyToOne(() => ReferencePlace, { nullable: false })
  @JoinColumn({ name: 'standard_code', foreignKeyConstraintName: 'FK_reference_place_mapping_standard_code' })
  standardPlace: ReferencePlace;

  @Column({ name: 'code_family', type: 'text', nullable: false })
  codeFamily: string;

  @Column({ name: 'match_method', type: 'text', nullable: false })
  matchMethod: string;

  @Column({ name: 'confidence', type: 'text', nullable: false })
  confidence: string;
}
