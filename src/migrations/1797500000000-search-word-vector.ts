import { MigrationInterface, QueryRunner } from 'typeorm';

// A vector for each word in the titles and summaries of the revisions the site shows or will show, for smart search's
// similar words (SW-1374). A dataset found by meaning alone shows the words in its text closest in meaning to the
// search's words, and comparing stored vectors means a search needs no extra call to the model service. Words are
// lower case and without accents. Each row records the model that made it, as vectors from different models can't be
// compared. The backfill removes the vectors of words no revision uses any more, and those of an old model.
export class SearchWordVector1797500000000 implements MigrationInterface {
  name = 'SearchWordVector1797500000000';

  public async up(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`
      CREATE TABLE "search_word_vector" (
        "language" varchar(5) NOT NULL,
        "word" text NOT NULL,
        "model" text NOT NULL,
        "vector" real[] NOT NULL,
        CONSTRAINT "PK_search_word_vector" PRIMARY KEY ("language", "word", "model")
      )
    `);
  }

  public async down(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`DROP TABLE "search_word_vector"`);
  }
}
