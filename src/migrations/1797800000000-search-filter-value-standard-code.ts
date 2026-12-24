import { MigrationInterface, QueryRunner } from 'typeorm';

// The standard place each copied filter value stands for, such as a Welsh local authority, so that search can later
// find a place by its code however a dataset names it. It is null for a value that isn't a known place. Removing a place
// from the standard list only clears it from the values, as they are a copy that a backfill can fill in again.
export class SearchFilterValueStandardCode1797800000000 implements MigrationInterface {
  name = 'SearchFilterValueStandardCode1797800000000';

  public async up(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`ALTER TABLE "search_filter_value" ADD "standard_code" text`);
    await queryRunner.query(`
      ALTER TABLE "search_filter_value" ADD CONSTRAINT "FK_search_filter_value_standard_code"
        FOREIGN KEY ("standard_code") REFERENCES "reference_place" ("code") ON DELETE SET NULL
    `);
  }

  public async down(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`ALTER TABLE "search_filter_value" DROP CONSTRAINT "FK_search_filter_value_standard_code"`);
    await queryRunner.query(`ALTER TABLE "search_filter_value" DROP COLUMN "standard_code"`);
  }
}
