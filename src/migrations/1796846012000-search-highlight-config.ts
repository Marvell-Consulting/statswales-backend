import { MigrationInterface, QueryRunner } from 'typeorm';

// A text search configuration for highlighting smart search results (SW-1374). It reads words as the simple
// configuration does, but takes accents off first, as the fts_simple column was built. So a search for "ol" or "ôl"
// highlights "ôl" in the text it shows, which keeps its accents.
export class SearchHighlightConfig1796846012000 implements MigrationInterface {
  name = 'SearchHighlightConfig1796846012000';

  public async up(queryRunner: QueryRunner): Promise<void> {
    // TypeORM's dropDatabase, which some tests use, leaves text search configurations behind, so replace any left over
    await queryRunner.query(`DROP TEXT SEARCH CONFIGURATION IF EXISTS search_simple_unaccent`);
    await queryRunner.query(`CREATE TEXT SEARCH CONFIGURATION search_simple_unaccent (COPY = simple)`);
    await queryRunner.query(`
      ALTER TEXT SEARCH CONFIGURATION search_simple_unaccent
        ALTER MAPPING FOR hword, hword_part, word WITH unaccent, simple
    `);
  }

  public async down(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`DROP TEXT SEARCH CONFIGURATION IF EXISTS search_simple_unaccent`);
  }
}
