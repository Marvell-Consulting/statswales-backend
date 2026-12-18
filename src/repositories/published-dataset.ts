import { performance } from 'node:perf_hooks';

import {
  FindOneOptions,
  And,
  Not,
  IsNull,
  LessThan,
  FindOptionsRelations,
  SelectQueryBuilder,
  Brackets
} from 'typeorm';
import { has, isObjectLike, omit, set } from 'lodash';
import { format as pgformat } from '@scaleleap/pg-format/lib/pg-format';

import { logger } from '../utils/logger';
import { consumerDataSource } from '../db/consumer-source';
import { dbManager } from '../db/database-manager';
import { FactTableToDimensionName } from '../interfaces/fact-table-column-to-dimension-name';
import { Dataset } from '../entities/dataset/dataset';
import { DatasetListItemDTO } from '../dtos/dataset-list-item-dto';
import { ResultsetWithCount } from '../interfaces/resultset-with-count';
import { Locale } from '../enums/locale';
import { Topic } from '../entities/dataset/topic';
import { Revision } from '../entities/dataset/revision';
import { SortByInterface } from '../interfaces/sort-by-interface';
import { SearchResultDTO } from '../dtos/search-result-dto';
import { SpellingCandidate } from '../interfaces/spelling-candidate';
import { UserGroup } from '../entities/user/user-group';

export const withAll: FindOptionsRelations<Dataset> = {
  createdBy: true,
  factTable: true,
  dimensions: { metadata: true, lookupTable: true },
  measure: { measureTable: true, lookupTable: true },
  publishedRevision: {
    metadata: true,
    revisionProviders: { provider: true, providerSource: true },
    revisionTopics: { topic: true }
  },
  revisions: true,
  replacementDataset: { publishedRevision: { metadata: true } }
};

// Dimension metadata and lookup tables are shared with any draft update, so they are not loaded here.
// The v1 dataset response takes dimension names from the published cube instead.
export const withConsumerDataset: FindOptionsRelations<Dataset> = {
  ...withAll,
  dimensions: true
};

export const withPublishedRevision: FindOptionsRelations<Dataset> = {
  createdBy: true,
  userGroup: { metadata: true, organisation: { metadata: true } },
  publishedRevision: {
    metadata: true,
    revisionProviders: { provider: true, providerSource: true },
    revisionTopics: { topic: true }
  },
  replacementDataset: { publishedRevision: { metadata: true } }
};

// a dataset archived with an auto-redirect to a replacement is hidden from all
// consumer listings — see SW-1276
const HIDE_REDIRECTED_ARCHIVED =
  'NOT (d.archived_at IS NOT NULL AND d.replacement_dataset_id IS NOT NULL AND d.replacement_auto_redirect = TRUE)';

// Spelling correction looks at this many of the most similar words in each word list
const SPELLING_CANDIDATES_PER_LIST = 100;
const SPELLING_SIMILARITY_THRESHOLD = 0.1;

export const PublishedDatasetRepository = consumerDataSource.getRepository(Dataset).extend({
  async getById(id: string, relations: FindOptionsRelations<Dataset> = {}): Promise<Dataset> {
    const start = performance.now();
    const now = new Date();
    const publishedRevRelations = relations.publishedRevision;

    const findOptions: FindOneOptions<Dataset> = {
      relations: omit(relations, 'publishedRevision'), // prevent direct use of publishedRevision relation
      where: {
        id,
        firstPublishedAt: And(Not(IsNull()), LessThan(now))
      }
    };

    if (has(relations, 'revisions')) {
      set(findOptions, 'where.revisions', {
        approvedAt: LessThan(now),
        publishAt: LessThan(now),
        unpublishedAt: IsNull()
      });
      set(findOptions, 'order', { revisions: { publishAt: 'DESC' } });
    }

    const dataset = await this.findOneOrFail(findOptions);

    if (publishedRevRelations) {
      const relations = isObjectLike(publishedRevRelations)
        ? (publishedRevRelations as FindOptionsRelations<Revision>)
        : undefined;

      // publishedRevision must be manually loaded to ensure the publish_at has passed
      const publishedRevision = await consumerDataSource.getRepository(Revision).findOne({
        where: { datasetId: id, approvedAt: LessThan(now), publishAt: LessThan(now), unpublishedAt: IsNull() },
        order: { publishAt: 'DESC' },
        relations
      });
      dataset.publishedRevision = publishedRevision;
    }

    const end = performance.now();
    const size = Math.round(Buffer.byteLength(JSON.stringify(dataset)) / 1024);
    const time = Math.round(end - start);

    if (size > 50 || time > 200) {
      logger.warn(`LARGE/SLOW Dataset ${id} loaded { size: ${size}kb, time: ${time}ms }`);
    } else {
      logger.debug(`Dataset ${id} loaded { size: ${size}kb, time: ${time}ms }`);
    }

    return dataset;
  },

  async listPublishedByLanguage(
    lang: Locale,
    page: number,
    limit: number
  ): Promise<ResultsetWithCount<DatasetListItemDTO>> {
    const qb = this.createQueryBuilder('d')
      .select([
        'd.id AS id',
        'r.title AS title',
        'd.first_published_at AS first_published_at',
        'r.publish_at AS last_updated_at',
        'd.archived_at AS archived_at'
      ])
      .innerJoin(
        (subQuery) => {
          // only join the latest published revision for each dataset
          return subQuery
            .select('DISTINCT ON (rev.dataset_id) rev.*, rm.title AS title')
            .from(Revision, 'rev')
            .innerJoin('rev.metadata', 'rm', 'rm.revision_id = rev.id AND rm.language LIKE :lang', { lang: `${lang}%` })
            .andWhere('rev.publish_at < NOW()')
            .andWhere('rev.approved_at < NOW()')
            .andWhere('rev.unpublished_at IS NULL')
            .orderBy('rev.dataset_id')
            .addOrderBy('rev.publish_at', 'DESC');
        },
        'r',
        'r.dataset_id = d.id'
      )
      .andWhere('d.first_published_at IS NOT NULL')
      .andWhere('d.first_published_at < NOW()')
      .andWhere(HIDE_REDIRECTED_ARCHIVED)
      .groupBy('d.id, r.id, r.title, d.first_published_at, r.publish_at, d.archived_at');

    const offset = (page - 1) * limit;
    const countQuery = qb.clone();
    const resultQuery = qb.orderBy('d.first_published_at', 'DESC').offset(offset).limit(limit);
    const [data, count] = await Promise.all([resultQuery.getRawMany(), countQuery.getCount()]);

    return { data, count };
  },

  async listPublishedTopics(lang: Locale, topicId?: string): Promise<Topic[]> {
    const latestPublishedRevisions = await consumerDataSource
      .getRepository(Revision)
      .createQueryBuilder('r')
      .select('DISTINCT ON (r.dataset_id) r.id AS id')
      .innerJoin('r.dataset', 'd')
      .where('r.publish_at < NOW()')
      .andWhere('r.approved_at < NOW()')
      .andWhere('r.unpublished_at IS NULL')
      .andWhere(HIDE_REDIRECTED_ARCHIVED)
      .orderBy('r.dataset_id')
      .addOrderBy('r.publish_at', 'DESC')
      .getRawMany();

    const revisionIds = latestPublishedRevisions.map((revision) => revision.id);

    if (revisionIds.length === 0) return [];

    const qb = this.manager.getRepository(Topic).createQueryBuilder('t');

    if (topicId) {
      qb.where('t.path LIKE :prefix', { prefix: `${topicId}.%` });
    } else {
      qb.where('t.path NOT LIKE :dotted', { dotted: '%.%' });
    }

    // include a topic if it — or any of its descendants — is tagged to a published revision
    qb.andWhere(
      `EXISTS (
        SELECT 1 FROM revision_topic rt
        INNER JOIN topic tagged ON tagged.id = rt.topic_id
        WHERE rt.revision_id IN (:...revisionIds)
          AND (tagged.path = t.path OR tagged.path LIKE t.path || '.%')
      )`,
      { revisionIds }
    );

    qb.orderBy(lang.includes(Locale.Welsh) ? 't.name_cy' : 't.name_en', 'ASC');

    return qb.getMany();
  },

  async listPublishedByTopic(
    topicId: string,
    lang: Locale,
    page: number,
    limit: number,
    sortBy?: SortByInterface[]
  ): Promise<ResultsetWithCount<DatasetListItemDTO>> {
    const qb = this.createQueryBuilder('d')
      .select([
        'd.id AS id',
        'r.title AS title',
        'd.first_published_at AS first_published_at',
        'r.publish_at AS last_updated_at',
        'd.archived_at AS archived_at'
      ])
      .innerJoin(
        (subQuery) => {
          // only include the latest published revision for each dataset, with their topics
          return subQuery
            .select(
              'DISTINCT ON (rev.dataset_id) rev.dataset_id, rev.id, rev.publish_at, rm.title AS title, ARRAY_AGG(rt.topic_id::TEXT) AS topic_ids'
            )
            .from(Revision, 'rev')
            .innerJoin('rev.metadata', 'rm', 'rm.revision_id = rev.id AND rm.language LIKE :lang', { lang: `${lang}%` })
            .innerJoin('rev.revisionTopics', 'rt')
            .andWhere('rev.publish_at < NOW()')
            .andWhere('rev.approved_at < NOW()')
            .andWhere('rev.unpublished_at IS NULL')
            .groupBy('rev.dataset_id, rev.id, rev.publish_at, rm.title')
            .orderBy('rev.dataset_id')
            .addOrderBy('rev.publish_at', 'DESC');
        },
        'r',
        'r.dataset_id = d.id'
      )
      .andWhere('r.topic_ids @> ARRAY[:topicId]', { topicId })
      .andWhere('d.first_published_at IS NOT NULL')
      .andWhere('d.first_published_at < NOW()')
      .andWhere(HIDE_REDIRECTED_ARCHIVED)
      .groupBy('d.id, r.id, r.title, d.first_published_at, r.publish_at, d.archived_at');

    const offset = (page - 1) * limit;
    const countQuery = qb.clone();
    const resultQuery = qb.offset(offset).limit(limit);

    if (!sortBy || sortBy.length === 0) {
      sortBy = [{ columnName: 'first_published_at', direction: 'DESC' }];
    }

    const sortOpts: Record<string, string> = {
      title: 'r.title',
      first_published_at: 'd.first_published_at',
      last_updated_at: 'r.publish_at'
    };

    sortBy.forEach((sort: SortByInterface) => {
      const column = sortOpts[sort.columnName];
      const direction = sort.direction === 'DESC' ? 'DESC' : 'ASC';
      resultQuery.addOrderBy(column, direction);
    });

    const [data, count] = await Promise.all([resultQuery.getRawMany(), countQuery.getCount()]);

    return { data, count };
  },

  // Resolves the publisher (UserGroup + Organisation) for a published dataset via the consumer pool,
  // so consumer routes don't have to borrow a publisher-pool connection from UserGroupRepository.
  async getPublisherOrganisation(datasetId: string): Promise<UserGroup | null> {
    const dataset = await this.findOne({
      where: { id: datasetId },
      relations: { userGroup: { metadata: true, organisation: { metadata: true } } }
    });

    return dataset?.userGroup ?? null;
  },

  async getCubeTableNames(revisionId: string): Promise<string[]> {
    const rows: { tablename: string }[] = await dbManager
      .getCubeDataSource()
      .query('SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname = $1;', [revisionId]);
    return rows.map((row) => row.tablename);
  },

  async getPublishedDimensionNames(revisionId: string): Promise<FactTableToDimensionName[]> {
    return dbManager
      .getCubeDataSource()
      .query(pgformat('SELECT DISTINCT fact_table_column, dimension_name, language FROM %I.filter_table;', revisionId));
  },

  async getHistoryById(datasetId: string): Promise<Revision[]> {
    const now = new Date();

    return consumerDataSource.getRepository(Revision).find({
      where: {
        datasetId,
        publishAt: And(Not(IsNull()), LessThan(now)),
        approvedAt: And(Not(IsNull()), LessThan(now)),
        unpublishedAt: IsNull()
      },
      order: {
        publishAt: 'DESC'
      },
      relations: { metadata: true }
    });
  },

  async searchBasic(
    locale: Locale,
    keywords: string,
    page?: number,
    limit?: number
  ): Promise<ResultsetWithCount<SearchResultDTO>> {
    const lang = locale.includes('en') ? Locale.EnglishGb : Locale.WelshGb;
    const offset = page && limit ? (page - 1) * limit : undefined;

    const baseQuery = getBaseSearchQuery(lang).andWhere('(pr.title ILIKE :keywords OR pr.summary ILIKE :keywords)', {
      keywords: `%${keywords}%`
    });

    const countRow = await baseQuery.clone().select('COUNT(DISTINCT d.id)', 'count').getRawOne();
    const count = parseInt((countRow?.count as string) ?? '0', 10);

    const resultQuery = baseQuery
      .clone()
      .select([
        'd.id AS id',
        'pr.title AS title',
        'pr.summary AS summary',
        'd.first_published_at AS first_published_at',
        'pr.publish_at AS last_updated_at',
        'd.archived_at AS archived_at'
      ]);

    if (offset !== undefined && limit !== undefined) {
      resultQuery.offset(offset).limit(limit);
    }

    logger.trace(resultQuery.getSql());
    const data = (await resultQuery.getRawMany()) as SearchResultDTO[];

    return { data, count };
  },

  async searchBasicSplit(
    locale: Locale,
    keywords: string,
    page?: number,
    limit?: number
  ): Promise<ResultsetWithCount<SearchResultDTO>> {
    const lang = locale.includes('en') ? Locale.EnglishGb : Locale.WelshGb;
    const offset = page && limit ? (page - 1) * limit : undefined;
    const words = keywords.split(/\s+/).filter((word) => word.length > 0);
    const baseQuery = getBaseSearchQuery(lang);

    baseQuery.andWhere(
      new Brackets((qb) => {
        words.forEach((word, i) => {
          const param = { [`word${i}`]: `%${word}%` };
          qb.andWhere(
            new Brackets((inner) => {
              inner.where(`pr.title ILIKE :word${i}`, param).orWhere(`pr.summary ILIKE :word${i}`, param);
            })
          );
        });
      })
    );

    const countRow = await baseQuery.clone().select('COUNT(DISTINCT d.id)', 'count').getRawOne();
    const count = parseInt((countRow?.count as string) ?? '0', 10);

    const resultQuery = baseQuery
      .clone()
      .select([
        'd.id AS id',
        'pr.title AS title',
        'pr.summary AS summary',
        'd.first_published_at AS first_published_at',
        'pr.publish_at AS last_updated_at',
        'd.archived_at AS archived_at'
      ]);

    if (offset !== undefined && limit !== undefined) {
      resultQuery.offset(offset).limit(limit);
    }

    logger.trace(resultQuery.getSql());
    const data = (await resultQuery.getRawMany()) as SearchResultDTO[];

    return { data, count };
  },

  async searchFTS(
    locale: Locale,
    keywords: string,
    forceSimple = false,
    page?: number,
    limit?: number
  ): Promise<ResultsetWithCount<SearchResultDTO>> {
    return searchByTsquery(locale, ftsQuery(locale, keywords, forceSimple), page, limit);
  },

  // Full-text search of the simple text with a search query the caller has already built, in Postgres's text form
  async searchSimpleTsquery(
    locale: Locale,
    tsquery: string,
    page?: number,
    limit?: number
  ): Promise<ResultsetWithCount<SearchResultDTO>> {
    return searchByTsquery(locale, simpleTsqueryQuery(tsquery), page, limit);
  },

  // The ids of every dataset searchFTS finds, in its order, for merging with other rankings before choosing a page
  async rankFTS(locale: Locale, keywords: string): Promise<string[]> {
    return rankByTsquery(locale, ftsQuery(locale, keywords));
  },

  // The ids of every dataset searchSimpleTsquery finds, in its order
  async rankSimpleTsquery(locale: Locale, tsquery: string): Promise<string[]> {
    return rankByTsquery(locale, simpleTsqueryQuery(tsquery));
  },

  // searchFTS's results for the given datasets, in the order given, whether or not they have the search's words.
  // Datasets the site doesn't show are left out.
  async searchResultsFTS(locale: Locale, keywords: string, ids: string[]): Promise<SearchResultDTO[]> {
    return searchResultsByIds(locale, ftsQuery(locale, keywords), ids);
  },

  // searchSimpleTsquery's results for the given datasets, as searchResultsFTS
  async searchResultsSimpleTsquery(locale: Locale, tsquery: string, ids: string[]): Promise<SearchResultDTO[]> {
    return searchResultsByIds(locale, simpleTsqueryQuery(tsquery), ids);
  },

  // The filter values, in the locale's language, of the datasets the site shows that have all the search's words, the
  // best match first, as searchFTS would match them
  async filterValueMatchesFTS(locale: Locale, keywords: string): Promise<FilterValueMatch[]> {
    return filterValueMatches(locale, ftsQuery(locale, keywords));
  },

  // filterValueMatchesFTS, with a search query the caller has already built, as searchSimpleTsquery
  async filterValueMatchesSimpleTsquery(locale: Locale, tsquery: string): Promise<FilterValueMatch[]> {
    return filterValueMatches(locale, simpleTsqueryQuery(tsquery));
  },

  // The filter values that are one of the given place names as a whole, so "Powys" matches "Powys" but not "Powys
  // Teaching Health Board". Values and names are compared the same way: lower case, without accents, and with any run
  // of punctuation or spaces as one space.
  async placeValueMatches(locale: Locale, names: string[]): Promise<FilterValueMatch[]> {
    const matches = await this.wholeValueMatches(locale, names);
    return matches.map(({ text: _text, firstPublishedAt: _firstPublishedAt, ...match }) => match);
  },

  // placeValueMatches for any text, with each match's text as it was given, so the caller can tell which text it
  // matched, and when its dataset was first published, so matches from this and yearMatches can be put in one order
  async wholeValueMatches(locale: Locale, texts: string[]): Promise<WholeValueMatch[]> {
    if (texts.length === 0) return [];
    const lang = locale.includes('en') ? Locale.EnglishGb : Locale.WelshGb;
    return getBaseSearchQuery(lang)
      .innerJoin('search_filter_value', 'sfv', 'sfv.revision_id = pr.revision_id AND sfv.language = :lang')
      .innerJoin(
        '(SELECT unnest(CAST(:texts AS text[])) AS name)',
        'searched',
        `${comparable('sfv.description')} = ${comparable('searched.name')}`,
        { texts }
      )
      .select([
        'd.id AS id',
        'sfv.dimension_name AS dimension',
        'sfv.fact_table_column AS column',
        'sfv.reference AS reference',
        'sfv.description AS value',
        'd.first_published_at AS "firstPublishedAt"'
      ])
      .addSelect('searched.name', 'text')
      .orderBy('d.first_published_at', 'DESC')
      .addOrderBy('sfv.dimension_name')
      .getRawMany();
  },

  // The date periods of the datasets the site shows that fall in any of the given years, as copied for search. A
  // filter's periods are the year-long ones if it has any, and otherwise the first of each year. Each has when its
  // dataset was first published, as wholeValueMatches does.
  async yearMatches(locale: Locale, years: number[]): Promise<YearMatch[]> {
    if (years.length === 0) return [];
    const lang = locale.includes('en') ? Locale.EnglishGb : Locale.WelshGb;
    const rows = await getBaseSearchQuery(lang)
      .innerJoin('search_date_period', 'sdp', 'sdp.revision_id = pr.revision_id AND sdp.language = :lang')
      .andWhere('sdp.year IN (:...years)', { years })
      .select([
        'd.id AS id',
        'sdp.dimension_name AS dimension',
        'sdp.fact_table_column AS column',
        'sdp.reference AS reference',
        'sdp.description AS value',
        'sdp.year AS year',
        'sdp.year_long AS "yearLong"',
        'd.first_published_at AS "firstPublishedAt"'
      ])
      .orderBy('d.first_published_at', 'DESC')
      .addOrderBy('sdp.dimension_name')
      .addOrderBy('sdp.year')
      .getRawMany();
    return rows.map((row) => ({ ...row, year: Number(row.year) }));
  },

  // The embeddings from the given model of the revision each dataset the site shows, in the given language
  async searchEmbeddings(
    locale: Locale,
    model: string
  ): Promise<{ dataset_id: string; revision_id: string; vector: number[] }[]> {
    const lang = locale.includes('en') ? Locale.EnglishGb : Locale.WelshGb;
    return getBaseSearchQuery(lang)
      .innerJoin(
        'search_embedding',
        'se',
        'se.revision_id = pr.revision_id AND se.language = :lang AND se.model = :model',
        { model }
      )
      .select(['d.id AS dataset_id', 'pr.revision_id AS revision_id', 'se.vector AS vector'])
      .getRawMany();
  },

  // Which of the given revisions are still the ones the site shows
  async shownRevisionsAmong(locale: Locale, revisionIds: string[]): Promise<string[]> {
    if (revisionIds.length === 0) return [];
    const lang = locale.includes('en') ? Locale.EnglishGb : Locale.WelshGb;
    const rows = (await getBaseSearchQuery(lang)
      .andWhere('pr.revision_id IN (:...revisionIds)', { revisionIds })
      .select('pr.revision_id', 'revision_id')
      .getRawMany()) as { revision_id: string }[];
    return rows.map((r) => r.revision_id);
  },

  /**
   * For each searched word that isn't a known word, the known words it could be a misspelling of. Known words are the
   * English word list, the Welsh word forms and the words in the titles and summaries of the revisions the site
   * shows, in either language. Candidates are those up to 2 letters longer or shorter with similar trigrams, plus
   * any given swap of 2 neighbouring letters that is a known word, as a swap breaks most of a short word's trigrams.
   * words must be lower case without accents, and swaps lists each word with one of its swaps.
   */
  async spellingCandidates(
    locale: Locale,
    words: string[],
    swaps: { word: string; swapped: string }[]
  ): Promise<SpellingCandidate[]> {
    if (words.length === 0) return [];

    const lang = locale.includes('en') ? Locale.EnglishGb : Locale.WelshGb;
    const [publishedSql, publishedParams] = getBaseSearchQuery(lang)
      .select('pr.revision_id', 'revision_id')
      .getQueryAndParameters();
    const param = (i: number): string => `$${publishedParams.length + i}`;

    const sql = `
      WITH published AS (${publishedSql}),
      published_ids AS (SELECT array_agg(revision_id) AS ids FROM published),
      -- ts_stat counts the words of the stored search text far faster than unnesting it, about 5 ms for each
      -- language against 50 ms for both
      by_language AS (
        SELECT l.language, s.word, s.nentry
          FROM published_ids p
          CROSS JOIN unnest(ARRAY[${param(5)}, ${param(6)}]::text[]) AS l(language)
          CROSS JOIN LATERAL ts_stat(format(
            'SELECT fts_simple FROM revision_metadata WHERE language = %L AND revision_id = ANY(%L)',
            l.language, coalesce(p.ids, '{}')
          )) s
      ),
      catalogue AS (
        SELECT word,
               sum(nentry)::int AS frequency,
               bool_or(language = ${param(5)}) AS welsh,
               bool_or(language = ${param(6)}) AS english
          FROM by_language
         WHERE word ~ '^[a-z]+$'
         GROUP BY word
      ),
      unknown AS (
        SELECT DISTINCT s.word
          FROM unnest(${param(1)}::text[]) AS s(word)
         WHERE NOT EXISTS (SELECT 1 FROM search_english_word e WHERE e.word = s.word)
           AND NOT EXISTS (SELECT 1 FROM search_word_form f WHERE f.form = s.word)
           AND NOT EXISTS (SELECT 1 FROM catalogue c WHERE c.word = s.word)
      ),
      near AS (
        SELECT u.word, e.word AS candidate
          FROM unknown u
          CROSS JOIN LATERAL (
            SELECT word FROM search_english_word
             WHERE word % u.word AND abs(length(word) - length(u.word)) <= 2
             ORDER BY similarity(word, u.word) DESC, word
             LIMIT ${param(4)}
          ) e
        UNION
        SELECT u.word, f.form
          FROM unknown u
          CROSS JOIN LATERAL (
            SELECT DISTINCT form, similarity(form, u.word) AS similarity FROM search_word_form
             WHERE form % u.word AND abs(length(form) - length(u.word)) <= 2
             ORDER BY similarity DESC, form
             LIMIT ${param(4)}
          ) f
        UNION
        SELECT u.word, c.word
          FROM unknown u
          JOIN catalogue c ON c.word % u.word AND abs(length(c.word) - length(u.word)) <= 2
        UNION
        SELECT u.word, s.swapped
          FROM unknown u
          JOIN unnest(${param(2)}::text[], ${param(3)}::text[]) AS s(word, swapped) ON s.word = u.word
      )
      SELECT n.word,
             n.candidate,
             similarity(n.candidate, n.word) AS similarity,
             coalesce(c.frequency, 0) AS frequency,
             (f.form IS NOT NULL OR coalesce(c.welsh, false)) AS welsh,
             (e.word IS NOT NULL OR coalesce(c.english, false)) AS english
        FROM near n
        LEFT JOIN catalogue c ON c.word = n.candidate
        LEFT JOIN search_english_word e ON e.word = n.candidate
        LEFT JOIN LATERAL (SELECT form FROM search_word_form WHERE form = n.candidate LIMIT 1) f ON true
       WHERE c.word IS NOT NULL OR e.word IS NOT NULL OR f.form IS NOT NULL
       ORDER BY n.word, n.candidate`;

    const params = [
      ...publishedParams,
      words,
      swaps.map((swap) => swap.word),
      swaps.map((swap) => swap.swapped),
      SPELLING_CANDIDATES_PER_LIST,
      Locale.WelshGb,
      Locale.EnglishGb
    ];

    // a low trigram threshold, because a swap or other change breaks many trigrams ("hosue" and "house" share 2 of
    // 10); edit distance then decides
    return consumerDataSource.transaction(async (em) => {
      await em.query(`SET LOCAL pg_trgm.similarity_threshold = ${SPELLING_SIMILARITY_THRESHOLD}`);
      return (await em.query(sql, params)) as SpellingCandidate[];
    });
  },

  async searchFuzzy(
    locale: Locale,
    keywords: string,
    page?: number,
    limit?: number
  ): Promise<ResultsetWithCount<SearchResultDTO>> {
    const lang = locale.includes('en') ? Locale.EnglishGb : Locale.WelshGb;
    const offset = page && limit ? (page - 1) * limit : undefined;
    const similarityThreshold = 0.5;

    const baseQuery = getBaseSearchQuery(lang).andWhere(
      `word_similarity(:keywords, pr.title) > :similarityThreshold
       OR word_similarity(:keywords, pr.summary) > :similarityThreshold`,
      { keywords, similarityThreshold }
    );

    const countRow = await baseQuery.clone().select('COUNT(DISTINCT d.id)', 'count').getRawOne();
    const count = parseInt((countRow?.count as string) ?? '0', 10);

    const resultQuery = baseQuery
      .clone()
      .select([
        'd.id AS id',
        'pr.title AS title',
        'pr.summary AS summary',
        'd.first_published_at AS first_published_at',
        'pr.publish_at AS last_updated_at',
        'd.archived_at AS archived_at',
        `GREATEST(
          word_similarity(pr.title, :keywords),
          word_similarity(pr.summary, :keywords)
        ) AS rank`
      ])
      .orderBy('rank', 'DESC')
      .addOrderBy('d.first_published_at', 'DESC');

    if (offset !== undefined && limit !== undefined) {
      resultQuery.offset(offset).limit(limit);
    }

    logger.trace(resultQuery.getSql());
    const data = (await resultQuery.getRawMany()) as SearchResultDTO[];

    return { data, count };
  }
});

// A full-text search of the published revisions in the locale's language: the text search configuration, the search
// query in SQL with its parameters, and the configuration that highlights the matched words. The english config
// searches the stemmed text, simple the unstemmed text.
interface KeywordQuery {
  textSearchConfig: 'english' | 'simple';
  tsquery: string;
  params: Record<string, string>;
  headlineConfig: string;
}

const ftsQuery = (locale: Locale, keywords: string, forceSimple = false): KeywordQuery => {
  const textSearchConfig = locale.includes('en') && !forceSimple ? 'english' : 'simple';
  return {
    textSearchConfig,
    tsquery: `websearch_to_tsquery('${textSearchConfig}', :keywords)`,
    params: { keywords },
    headlineConfig: textSearchConfig
  };
};

// highlighted with accents taken off, as the search query's words have them taken off
const simpleTsqueryQuery = (tsquery: string): KeywordQuery => ({
  textSearchConfig: 'simple',
  tsquery: 'CAST(:tsquery AS tsquery)',
  params: { tsquery },
  headlineConfig: 'search_simple_unaccent'
});

const searchColumn = (q: KeywordQuery): string => (q.textSearchConfig === 'english' ? 'pr.fts' : 'pr.fts_simple');

// The datasets the site shows that have the search's words
const keywordMatches = (locale: Locale, q: KeywordQuery): SelectQueryBuilder<Dataset> => {
  const lang = locale.includes('en') ? Locale.EnglishGb : Locale.WelshGb;
  return getBaseSearchQuery(lang)
    .andWhere(`${searchColumn(q)} @@ ${q.tsquery}`)
    .setParameters(q.params);
};

// Selects a search result's columns, with its rank and the search's words highlighted
const selectSearchResult = (qb: SelectQueryBuilder<Dataset>, q: KeywordQuery): SelectQueryBuilder<Dataset> =>
  qb
    .select([
      'd.id AS id',
      'pr.title AS title',
      'pr.summary AS summary',
      'd.first_published_at AS first_published_at',
      'pr.publish_at AS last_updated_at',
      'd.archived_at AS archived_at'
    ])
    .addSelect(`ts_rank(${searchColumn(q)}, ${q.tsquery}) AS rank`)
    .addSelect(
      `ts_headline(
      '${q.headlineConfig}',
      COALESCE(pr.title, ''),
      ${q.tsquery},
      'StartSel=<mark>, StopSel=</mark>, HighlightAll=TRUE'
    ) AS match_title`
    )
    .addSelect(
      `ts_headline(
      '${q.headlineConfig}',
      COALESCE(pr.summary, ''),
      ${q.tsquery},
      'StartSel=<mark>, StopSel=</mark>, MaxFragments=3, MaxWords=30, MinWords=15'
    ) AS match_summary`
    );

const searchByTsquery = async (
  locale: Locale,
  q: KeywordQuery,
  page?: number,
  limit?: number
): Promise<ResultsetWithCount<SearchResultDTO>> => {
  const offset = page && limit ? (page - 1) * limit : undefined;
  const baseQuery = keywordMatches(locale, q);
  const countRow = await baseQuery.clone().select('COUNT(DISTINCT d.id)', 'count').getRawOne();
  const count = parseInt((countRow?.count as string) ?? '0', 10);

  const resultQuery = selectSearchResult(baseQuery.clone(), q)
    .orderBy('rank', 'DESC')
    .addOrderBy('d.first_published_at', 'DESC');

  if (offset !== undefined && limit !== undefined) {
    resultQuery.offset(offset).limit(limit);
  }

  logger.trace(resultQuery.getSql());
  const data = (await resultQuery.getRawMany()) as SearchResultDTO[];

  return { data, count };
};

const rankByTsquery = async (locale: Locale, q: KeywordQuery): Promise<string[]> => {
  const rows = (await keywordMatches(locale, q)
    .select('d.id', 'id')
    .addSelect(`ts_rank(${searchColumn(q)}, ${q.tsquery})`, 'rank')
    .orderBy('rank', 'DESC')
    .addOrderBy('d.first_published_at', 'DESC')
    .getRawMany()) as { id: string }[];
  return rows.map((r) => r.id);
};

const searchResultsByIds = async (locale: Locale, q: KeywordQuery, ids: string[]): Promise<SearchResultDTO[]> => {
  if (ids.length === 0) return [];
  const lang = locale.includes('en') ? Locale.EnglishGb : Locale.WelshGb;
  const query = getBaseSearchQuery(lang).andWhere('d.id IN (:...ids)', { ids }).setParameters(q.params);
  const rows = (await selectSearchResult(query, q).getRawMany()) as SearchResultDTO[];
  const byId = new Map(rows.map((r) => [r.id, r]));
  return ids.flatMap((id) => byId.get(id) ?? []);
};

// A filter value that has all the search's words, and the dataset it belongs to
export interface FilterValueMatch {
  id: string;
  dimension: string;
  column: string;
  reference: string;
  value: string;
}

// A filter value that is the whole of some text, with the text as it was compared
export interface WholeValueMatch extends FilterValueMatch {
  text: string;
  firstPublishedAt: Date | null;
}

// A date period in a year, and the dataset it belongs to
export interface YearMatch extends FilterValueMatch {
  year: number;
  yearLong: boolean;
  firstPublishedAt: Date | null;
}

// SQL to compare text without regard to case, accents or punctuation: lower case, without accents, and with any run of
// other characters as one space
const comparable = (text: string): string =>
  `btrim(regexp_replace(lower(unaccent(${text})), '[^[:alnum:]]+', ' ', 'g'))`;

// The copied filter values of the revisions the site shows, searched as their titles and summaries are: the english
// configuration for English and simple for Welsh
const filterValueMatches = async (locale: Locale, q: KeywordQuery): Promise<FilterValueMatch[]> => {
  const lang = locale.includes('en') ? Locale.EnglishGb : Locale.WelshGb;
  return getBaseSearchQuery(lang)
    .innerJoin('search_filter_value', 'sfv', 'sfv.revision_id = pr.revision_id AND sfv.language = :lang')
    .andWhere(`sfv.tsv @@ ${q.tsquery}`)
    .setParameters(q.params)
    .select([
      'd.id AS id',
      'sfv.dimension_name AS dimension',
      'sfv.fact_table_column AS column',
      'sfv.reference AS reference',
      'sfv.description AS value'
    ])
    .addSelect(`ts_rank(sfv.tsv, ${q.tsquery})`, 'rank')
    .orderBy('rank', 'DESC')
    .addOrderBy('d.first_published_at', 'DESC')
    .addOrderBy('sfv.description')
    .getRawMany();
};

const getBaseSearchQuery = (lang: Locale): SelectQueryBuilder<Dataset> => {
  const latestPublishedRevisionCte = consumerDataSource
    .createQueryBuilder()
    .select([
      'rev.dataset_id AS dataset_id',
      'rev.id AS revision_id',
      'rev.publish_at AS publish_at',
      'rm.title AS title',
      'rm.summary AS summary',
      'rm.fts AS fts',
      'rm.fts_simple AS fts_simple'
    ])
    .from(Revision, 'rev')
    .innerJoin('rev.metadata', 'rm', 'rm.language = :lang', { lang })
    .where('rev.publish_at < NOW()')
    .andWhere('rev.approved_at < NOW()')
    .andWhere('rev.unpublished_at IS NULL')
    .distinctOn(['rev.dataset_id'])
    .orderBy('rev.dataset_id')
    .addOrderBy('rev.publish_at', 'DESC');

  const baseQb = consumerDataSource
    .createQueryBuilder(Dataset, 'd')
    .addCommonTableExpression(latestPublishedRevisionCte, 'published_rev')
    .innerJoin('published_rev', 'pr', 'pr.dataset_id = d.id')
    .andWhere('d.first_published_at IS NOT NULL')
    .andWhere('d.first_published_at < NOW()')
    .andWhere(HIDE_REDIRECTED_ARCHIVED);

  return baseQb;
};
