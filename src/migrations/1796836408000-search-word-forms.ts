import { MigrationInterface, QueryRunner } from 'typeorm';

// Tables for smart search's Welsh word forms (SW-1374). search_word_form holds every form of a Welsh word with
// its base word, from the Bangor Welsh Lexicon, so a search for one form can match the others. search_source_file
// records which version of each source file was loaded, and under which version of the loading rules, so the load
// command can skip a file it has already loaded. Each source fills its own table, and row_count is that table's
// row count after the load.
export class SearchWordForms1796836408000 implements MigrationInterface {
  name = 'SearchWordForms1796836408000';

  public async up(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`
      CREATE TABLE "search_word_form" (
        "form" text NOT NULL,
        "base" text NOT NULL,
        "pos" text NOT NULL,
        CONSTRAINT "PK_search_word_form" PRIMARY KEY ("form", "base", "pos")
      )
    `);
    await queryRunner.query(`CREATE INDEX "IDX_search_word_form_base" ON "search_word_form" ("base")`);

    await queryRunner.query(`
      CREATE TABLE "search_source_file" (
        "name" text NOT NULL,
        "sha256" text NOT NULL,
        "rules_version" integer NOT NULL,
        "row_count" integer NOT NULL,
        "loaded_at" timestamptz NOT NULL DEFAULT now(),
        CONSTRAINT "PK_search_source_file" PRIMARY KEY ("name")
      )
    `);
  }

  public async down(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`DROP TABLE "search_source_file"`);
    await queryRunner.query(`DROP TABLE "search_word_form"`);
  }
}
