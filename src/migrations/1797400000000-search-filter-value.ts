import { MigrationInterface, QueryRunner } from 'typeorm';

// A copy of each revision's filter values, for smart search's filter value search (SW-1374). A value is found when its
// description has the search's words, so a dataset can be found by a value, such as "Asthma", that isn't in its title
// or summary. The copy is taken from the revision's filter table when the revision is approved, and a backfill keeps
// it for the revisions the site shows or will show. tsv is set when the row is written: the english configuration for
// English rows and simple for Welsh rows, both with accents taken off, as the titles and summaries are searched.
// Rows go with their revision.
export class SearchFilterValue1797400000000 implements MigrationInterface {
  name = 'SearchFilterValue1797400000000';

  public async up(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`
      CREATE TABLE "search_filter_value" (
        "revision_id" uuid NOT NULL,
        "language" varchar(5) NOT NULL,
        "fact_table_column" text NOT NULL,
        "dimension_name" text NOT NULL,
        "reference" text NOT NULL,
        "description" text NOT NULL,
        "tsv" tsvector NOT NULL,
        CONSTRAINT "PK_search_filter_value" PRIMARY KEY ("revision_id", "language", "fact_table_column", "reference"),
        CONSTRAINT "FK_search_filter_value_revision_id" FOREIGN KEY ("revision_id")
          REFERENCES "revision" ("id") ON DELETE CASCADE
      )
    `);
    await queryRunner.query(`CREATE INDEX "IDX_search_filter_value_tsv" ON "search_filter_value" USING GIN ("tsv")`);
  }

  public async down(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`DROP TABLE "search_filter_value"`);
  }
}
