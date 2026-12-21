import { Level } from 'pino';

import { AppConfig } from '../app-config.interface';
import { AppEnv } from '../env.enum';
import { SessionStore } from '../session-store.enum';
import { FileStore } from '../file-store.enum';
import { Locale } from '../../enums/locale';

const ONE_DAY_MS = 24 * 60 * 60 * 1000;
const DEFAULT_TIMEOUT_MS = 2500;
const DEFAULT_MODEL_TIMEOUT_MS = 500;
const DEFAULT_RELATED_LIMIT = 10;
const DEFAULT_SIMILAR_WORD_THRESHOLD = 0.91;
// picked with the draft search test set in December 2026: the model scores Welsh text higher than English, related or
// not, so each language has its own
const DEFAULT_RELATED_MIN_SCORE_ENGLISH = 0.81;
const DEFAULT_RELATED_MIN_SCORE_WELSH = 0.8;
// also picked with the draft test set: the model scores some searches high against every dataset, Welsh ones
// especially, so a dataset must also stand out from the search's median score
const DEFAULT_RELATED_MIN_MARGIN = 0.03;

// a whole number above zero (leading zeros allowed), or the fallback for anything else, such as '100ms',
// '-5', '0' or '1.5'
const parsePositiveInt = (value: string | undefined, fallback: number): number => {
  const trimmed = value?.trim() ?? '';
  const parsed = /^\d+$/.test(trimmed) ? parseInt(trimmed, 10) : 0;
  return parsed > 0 ? parsed : fallback;
};

// a number from 0 to 1, or the fallback for anything else
const parseFraction = (value: string | undefined, fallback: number): number => {
  const trimmed = value?.trim() ?? '';
  const parsed = /^\d*\.?\d+$/.test(trimmed) ? parseFloat(trimmed) : NaN;
  return parsed >= 0 && parsed <= 1 ? parsed : fallback;
};

export const getDefaultConfig = (): AppConfig => {
  return {
    env: AppEnv.Default, // MUST be overridden by other configs
    build: {
      gitSha: process.env.GIT_SHA || 'unknown'
    },
    frontend: {
      port: parseInt(process.env.FRONTEND_PORT || '3000', 10),
      url: process.env.FRONTEND_URL!
    },
    backend: {
      port: parseInt(process.env.BACKEND_PORT || '3000', 10),
      url: process.env.BACKEND_URL!
    },
    language: {
      availableTranslations: [Locale.English, Locale.Welsh],
      supportedLocales: [Locale.EnglishGb, Locale.WelshGb],
      fallback: Locale.English
    },
    healthcheck: {
      dbTimeoutMs: process.env.HEALTH_DB_TIMEOUT_MS
        ? parseInt(process.env.HEALTH_DB_TIMEOUT_MS, 10)
        : DEFAULT_TIMEOUT_MS,
      storageTimeoutMs: process.env.HEALTH_STORAGE_TIMEOUT_MS
        ? parseInt(process.env.HEALTH_STORAGE_TIMEOUT_MS, 10)
        : DEFAULT_TIMEOUT_MS,
      dbStatsKey: process.env.HEALTH_DB_STATS_KEY?.trim() || undefined
    },
    session: {
      store: SessionStore.Redis,
      secret: process.env.SESSION_SECRET!,
      secure: true,
      maxAge: parseInt(process.env.SESSION_MAX_AGE || ONE_DAY_MS.toString(), 10),
      redisUrl: process.env.REDIS_URL,
      redisPassword: process.env.REDIS_ACCESS_KEY
    },
    logger: {
      level: (process.env.LOG_LEVEL as Level) || 'info',
      memUsage: process.env.MEM_USAGE ? process.env.MEM_USAGE.toLowerCase() == 'true' : false,
      memoryLogIntervalMs: parseInt(process.env.MEMORY_LOG_INTERVAL_MS || '300000', 10)
    },
    rateLimit: {
      windowMs: 60000,
      maxRequests: 100,
      bypassToken: process.env.RATE_LIMIT_BYPASS_TOKEN || undefined
    },
    requestTimeout: {
      defaultMs: parseInt(process.env.REQUEST_TIMEOUT_MS || '30000', 10),
      longMs: parseInt(process.env.REQUEST_TIMEOUT_LONG_MS || '300000', 10)
    },
    database: {
      host: process.env.DB_HOST!,
      port: parseInt(process.env.DB_PORT || '5432', 10),
      username: process.env.DB_USERNAME!,
      password: process.env.DB_PASSWORD!,
      database: process.env.DB_DATABASE!,
      ssl: true,
      synchronize: false,
      poolSize: parseInt(process.env.DB_POOL_SIZE || '10', 10),
      consumerPoolSize: parseInt(process.env.DB_POOL_SIZE_CONSUMER || process.env.DB_POOL_SIZE || '10', 10),
      publisherPoolSize: parseInt(process.env.DB_POOL_SIZE_PUBLISHER || process.env.DB_POOL_SIZE || '10', 10),
      maxUses: parseInt(process.env.DB_MAX_USES || '7500', 10),
      idleTimeoutMs: parseInt(process.env.DB_IDLE_TIMEOUT_MS || '10000', 10),
      connectionTimeoutMs: parseInt(process.env.DB_CONNECTION_TIMEOUT_MS || '2000', 10),
      appStatementTimeoutMs: parseInt(process.env.DB_APP_STATEMENT_TIMEOUT_MS || '30000', 10),
      cubeStatementTimeoutMs: parseInt(process.env.DB_CUBE_STATEMENT_TIMEOUT_MS || '120000', 10),
      // Set in the Docker image, so deployed servers migrate as they start. Off for local development and tests.
      runMigrationsOnStart: process.env.DB_RUN_MIGRATIONS_ON_START === 'true'
    },
    auth: {
      providers: [],
      jwt: {
        secret: process.env.JWT_SECRET!,
        expiresIn: process.env.JWT_EXPIRES_IN || '6h',
        secure: true,
        cookieDomain: process.env.JWT_COOKIE_DOMAIN!
      },
      entraid: {
        url: process.env.ENTRAID_URL!,
        clientId: process.env.ENTRAID_CLIENT_ID!,
        clientSecret: process.env.ENTRAID_CLIENT_SECRET!
      }
    },
    storage: {
      store: FileStore.DataLake,
      blob: {
        url: process.env.AZURE_BLOB_STORAGE_URL!,
        accountName: process.env.AZURE_BLOB_STORAGE_ACCOUNT_NAME!,
        accountKey: process.env.AZURE_BLOB_STORAGE_ACCOUNT_KEY!,
        containerName: process.env.AZURE_BLOB_STORAGE_CONTAINER_NAME!
      },
      datalake: {
        url:
          process.env.AZURE_DATALAKE_STORAGE_URL ||
          `https://${process.env.AZURE_DATALAKE_STORAGE_ACCOUNT_NAME}.dfs.core.windows.net`,
        accountName: process.env.AZURE_DATALAKE_STORAGE_ACCOUNT_NAME!,
        accountKey: process.env.AZURE_DATALAKE_STORAGE_ACCOUNT_KEY!,
        fileSystemName: process.env.AZURE_DATALAKE_STORAGE_FILESYSTEM_NAME!
      }
    },
    duckdb: {
      threads: process.env.DUCKDB_THREADS ? parseInt(process.env.DUCKDB_THREADS, 10) : 1,
      memory: process.env.DUCKDB_MEMORY || '256MB',
      writeTimeOut: process.env.DUCKDB_WRITE_TIMEOUT ? parseInt(process.env.DUCKDB_WRITE_TIMEOUT, 10) : 150,
      maxConcurrency: process.env.DUCKDB_MAX_CONCURRENCY ? parseInt(process.env.DUCKDB_MAX_CONCURRENCY, 10) : 5
    },
    clamav: {
      host: process.env.CLAMAV_HOST || 'localhost',
      port: parseInt(process.env.CLAMAV_PORT || '3310', 10),
      timeout: parseInt(process.env.CLAMAV_TIMEOUT || '60000', 10)
    },
    cube_builder: {
      preserve_failed: false
    },
    search: {
      wordForms: process.env.SEARCH_WORD_FORMS === 'true',
      bothLanguages: process.env.SEARCH_BOTH_LANGUAGES === 'true',
      spelling: process.env.SEARCH_SPELLING === 'true',
      languageNotice: process.env.SEARCH_LANGUAGE_NOTICE === 'true',
      filterValues: process.env.SEARCH_FILTER_VALUES === 'true',
      meaning: process.env.SEARCH_MEANING === 'true',
      matchDetails: process.env.SEARCH_MATCH_DETAILS === 'true',
      places: process.env.SEARCH_PLACES === 'true',
      dimensions: process.env.SEARCH_DIMENSIONS === 'true',
      modelServiceUrl: process.env.SEARCH_MODEL_SERVICE_URL || '',
      modelTimeoutMs: parsePositiveInt(process.env.SEARCH_MODEL_TIMEOUT_MS, DEFAULT_MODEL_TIMEOUT_MS),
      relatedLimit: parsePositiveInt(process.env.SEARCH_RELATED_LIMIT, DEFAULT_RELATED_LIMIT),
      relatedMinScoreEnglish: parseFraction(process.env.SEARCH_RELATED_MIN_SCORE_EN, DEFAULT_RELATED_MIN_SCORE_ENGLISH),
      relatedMinScoreWelsh: parseFraction(process.env.SEARCH_RELATED_MIN_SCORE_CY, DEFAULT_RELATED_MIN_SCORE_WELSH),
      relatedMinMarginEnglish: parseFraction(process.env.SEARCH_RELATED_MIN_MARGIN_EN, DEFAULT_RELATED_MIN_MARGIN),
      relatedMinMarginWelsh: parseFraction(process.env.SEARCH_RELATED_MIN_MARGIN_CY, DEFAULT_RELATED_MIN_MARGIN),
      similarWordThreshold: parseFraction(process.env.SEARCH_SIMILAR_WORD_THRESHOLD, DEFAULT_SIMILAR_WORD_THRESHOLD)
    }
  };
};
