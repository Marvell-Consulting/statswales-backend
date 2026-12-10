import { MigrationInterface, QueryRunner } from 'typeorm';

// Tables for smart search's spelling correction (SW-1374). search_english_word holds a British English word list, so
// real words are never corrected. Corrections are found by trigram similarity, so the English words and the Welsh
// word forms both get a trigram index. pg_trgm is already enabled (EnableTrigram1764675857781).
export class SearchSpelling1796856000000 implements MigrationInterface {
  name = 'SearchSpelling1796856000000';

  public async up(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`
      CREATE TABLE "search_english_word" (
        "word" text NOT NULL,
        CONSTRAINT "PK_search_english_word" PRIMARY KEY ("word")
      )
    `);
    await queryRunner.query(
      `CREATE INDEX "IDX_search_english_word_trgm" ON "search_english_word" USING gin ("word" gin_trgm_ops)`
    );
    await queryRunner.query(
      `CREATE INDEX "IDX_search_word_form_form_trgm" ON "search_word_form" USING gin ("form" gin_trgm_ops)`
    );
  }

  public async down(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`DROP INDEX "IDX_search_word_form_form_trgm"`);
    await queryRunner.query(`DROP TABLE "search_english_word"`);
  }
}
