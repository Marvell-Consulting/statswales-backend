import { MigrationInterface, QueryRunner } from 'typeorm';

// Embeddings of each revision's title and summary, for smart search's search by meaning (SW-1374). Each row records
// the model that made it, and a search only uses embeddings from the model the model service is running, as
// embeddings from different models can't be compared. Embedding a revision again replaces its rows from every model,
// and a backfill re-embeds every revision after a change of model. text_hash is the sha256 of the text that was
// embedded, so a later run can tell whether the text has changed. The vectors are plain real arrays: each backend
// replica scores them in memory, so pgvector isn't needed. Rows go with their revision.
export class SearchEmbedding1797266700000 implements MigrationInterface {
  name = 'SearchEmbedding1797266700000';

  public async up(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`
      CREATE TABLE "search_embedding" (
        "revision_id" uuid NOT NULL,
        "language" varchar(5) NOT NULL,
        "model" text NOT NULL,
        "text_hash" text NOT NULL,
        "vector" real[] NOT NULL,
        "created_at" timestamptz NOT NULL DEFAULT now(),
        CONSTRAINT "PK_search_embedding" PRIMARY KEY ("revision_id", "language", "model"),
        CONSTRAINT "FK_search_embedding_revision_id" FOREIGN KEY ("revision_id")
          REFERENCES "revision" ("id") ON DELETE CASCADE
      )
    `);
  }

  public async down(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`DROP TABLE "search_embedding"`);
  }
}
