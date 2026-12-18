import { Level } from 'pino';

import { Locale } from '../enums/locale';
import { AuthProvider } from '../enums/auth-providers';

import { AppEnv } from './env.enum';
import { SessionStore } from './session-store.enum';
import { FileStore } from './file-store.enum';

export interface JWTConfig {
  secret: string;
  expiresIn: string;
  secure: boolean;
  cookieDomain: string;
}

export interface EntraIdConfig {
  url: string;
  clientId: string;
  clientSecret: string;
}

export interface AppConfig {
  env: AppEnv;
  build: {
    gitSha: string;
  };
  frontend: {
    port: number;
    url: string;
  };
  backend: {
    port: number;
    url: string;
  };
  healthcheck: {
    dbTimeoutMs: number;
    storageTimeoutMs: number;
    dbStatsKey?: string; // when set, /healthcheck/db requires a matching x-healthcheck-key header
  };
  language: {
    availableTranslations: Locale[];
    supportedLocales: Locale[];
    fallback: Locale;
  };
  session: {
    store: SessionStore;
    secret: string;
    secure: boolean;
    maxAge: number;
    redisUrl?: string;
    redisPassword?: string;
  };
  logger: {
    level: Level | 'silent';
    memUsage: boolean;
    // How often to log the process's memory breakdown. 0 turns it off.
    memoryLogIntervalMs: number;
  };
  rateLimit: {
    windowMs: number;
    maxRequests: number;
    bypassToken?: string;
  };
  requestTimeout: {
    defaultMs: number;
    longMs: number;
  };
  database: {
    host: string;
    port: number;
    username: string;
    password: string;
    database: string;
    ssl?: boolean;
    synchronize?: boolean;
    poolSize?: number;
    consumerPoolSize?: number;
    publisherPoolSize?: number;
    maxUses?: number;
    idleTimeoutMs?: number;
    connectionTimeoutMs?: number;
    appStatementTimeoutMs?: number;
    cubeStatementTimeoutMs?: number;
    runMigrationsOnStart?: boolean;
  };
  auth: {
    providers: AuthProvider[];
    jwt: JWTConfig;
    entraid: EntraIdConfig;
  };
  storage: {
    store: FileStore;
    blob: {
      url: string;
      accountName: string;
      accountKey: string;
      containerName: string;
    };
    datalake: {
      url: string;
      accountName: string;
      accountKey: string;
      fileSystemName: string;
    };
  };
  duckdb: {
    threads: number;
    memory: string;
    writeTimeOut: number;
    maxConcurrency: number;
  };
  clamav: {
    host: string;
    port: number;
    timeout: number;
  };
  cube_builder: {
    preserve_failed: boolean;
  };
  // smart search features, each off unless its environment variable is exactly 'true' (see SmartSearchService)
  search: {
    wordForms: boolean;
    bothLanguages: boolean;
    spelling: boolean;
    languageNotice: boolean;
    filterValues: boolean;
    meaning: boolean;
    // each result says how it was found, and the counts of matches and related datasets are given separately
    matchDetails: boolean;
    // a search for a subject in a place, such as "unemployment in Cardiff", also matches the datasets with the subject
    // in their title or summary and the place as a filter value (needs filterValues)
    places: boolean;
    // a search for several whole filter values, such as "asthma Cardiff and Vale 2024", also matches the datasets
    // with each of them in a different filter, where a value can be a place or a year (needs filterValues)
    dimensions: boolean;
    modelServiceUrl: string;
    modelTimeoutMs: number;
    // the most datasets found by meaning alone that a search returns, after the datasets that match its words
    relatedLimit: number;
    // how close in meaning, from 0 to 1, a dataset must be to the search to be found by meaning, on the English and the
    // Welsh site. The model scores Welsh text higher, so Welsh needs its own
    relatedMinScoreEnglish: number;
    relatedMinScoreWelsh: number;
    // how far, from 0 to 1, a dataset found by meaning must also score above the search's median score over every
    // dataset, on the English and the Welsh site. 0 turns it off
    relatedMinMarginEnglish: number;
    relatedMinMarginWelsh: number;
    // how close in meaning, from 0 to 1, a word in a related dataset's text must be to a search word to be shown as
    // a similar word
    similarWordThreshold: number;
  };
}

// list any optional leaf properties here so we can ignore missing values when we check the config on boot.
// matched against the final segment of the config path (eg. 'session.redisUrl' -> 'redisUrl'), never as a
// substring, so this must only ever contain full property names.
// it would be nice to get them directly from the interface, but interfaces are compile-time only
export const optionalProperties = ['redisUrl', 'redisPassword', 'bypassToken', 'dbStatsKey', 'modelServiceUrl'];

// config blocks that hold real secrets/credentials which are only exercised once the corresponding auth
// provider or storage backend is actually selected. They can legitimately be left unset in any
// environment (local, CI or deployed) while that specific provider/backend isn't the one in use - but
// once it is selected, its credentials are required everywhere (see isBlockInUse in check-config.ts,
// which requires eg. storage.datalake.* when storage.store === 'datalake', even locally). This matches
// getFileService(), which only ever constructs the selected backend.
export const credentialBlocks = ['entraid', 'blob', 'datalake'];
