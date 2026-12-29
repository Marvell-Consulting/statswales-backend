import { MigrationInterface, QueryRunner } from 'typeorm';

// The standard list of Welsh local authorities, and the codes and labels in published data that stand for each one.
// Both tables are filled by a seeder from the files in src/resources/reference-data/local-authorities, and nothing
// else writes to them. The unique constraint is NULLS NOT DISTINCT, so a pair with no dataset scope can't be added
// twice. only_for_dataset has no foreign key, because the dataset may not exist in every environment.
export class ReferencePlace1797700000000 implements MigrationInterface {
  name = 'ReferencePlace1797700000000';

  public async up(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`
      CREATE TABLE "reference_place" (
        "code" text NOT NULL,
        "name_en" text NOT NULL,
        "name_cy" text NOT NULL,
        "sort_order" integer NOT NULL,
        "row_type" text NOT NULL,
        "legacy_code" text,
        "valid_from" date NOT NULL,
        CONSTRAINT "PK_reference_place_code" PRIMARY KEY ("code")
      )
    `);
    await queryRunner.query(`
      CREATE TABLE "reference_place_mapping" (
        "id" SERIAL NOT NULL,
        "source_code" text NOT NULL,
        "source_label_en" text NOT NULL,
        "only_for_dataset" uuid,
        "standard_code" text NOT NULL,
        "code_family" text NOT NULL,
        "match_method" text NOT NULL,
        "confidence" text NOT NULL,
        CONSTRAINT "PK_reference_place_mapping_id" PRIMARY KEY ("id"),
        CONSTRAINT "UQ_reference_place_mapping_source"
          UNIQUE NULLS NOT DISTINCT ("source_code", "source_label_en", "only_for_dataset"),
        CONSTRAINT "FK_reference_place_mapping_standard_code" FOREIGN KEY ("standard_code")
          REFERENCES "reference_place" ("code")
      )
    `);
  }

  public async down(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`DROP TABLE "reference_place_mapping"`);
    await queryRunner.query(`DROP TABLE "reference_place"`);
  }
}
