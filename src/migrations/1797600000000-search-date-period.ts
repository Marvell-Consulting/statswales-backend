import { MigrationInterface, QueryRunner } from 'typeorm';

// A copy of each revision's date periods, for smart search by year (SW-1374): a search such as "population 2023" can
// be matched to the datasets that have data for 2023. There is one row for each date filter, language and year, so the
// table stays small however long a series is: the year-long periods of a filter are stored under the year they start
// in (a rolling year under the year it ends in), and a filter with none stores its first period of each year. The copy
// is taken from the revision's date lookup table when the revision is approved, and a backfill keeps it for the
// revisions the site shows or will show. Rows go with their revision.
export class SearchDatePeriod1797600000000 implements MigrationInterface {
  name = 'SearchDatePeriod1797600000000';

  public async up(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`
      CREATE TABLE "search_date_period" (
        "revision_id" uuid NOT NULL,
        "language" varchar(5) NOT NULL,
        "fact_table_column" text NOT NULL,
        "dimension_name" text NOT NULL,
        "year" smallint NOT NULL,
        "reference" text NOT NULL,
        "description" text NOT NULL,
        "year_long" boolean NOT NULL,
        CONSTRAINT "PK_search_date_period" PRIMARY KEY ("revision_id", "language", "fact_table_column", "year"),
        CONSTRAINT "FK_search_date_period_revision_id" FOREIGN KEY ("revision_id")
          REFERENCES "revision" ("id") ON DELETE CASCADE
      )
    `);
    await queryRunner.query(`CREATE INDEX "IDX_search_date_period_year" ON "search_date_period" ("year")`);
  }

  public async down(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`DROP TABLE "search_date_period"`);
  }
}
