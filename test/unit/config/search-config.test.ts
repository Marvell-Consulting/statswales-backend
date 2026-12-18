import { getCIConfig } from '../../../src/config/envs/ci';
import { getDefaultConfig } from '../../../src/config/envs/default';
import { getLocalConfig } from '../../../src/config/envs/local';

const FLAG_ENV_VARS = {
  wordForms: 'SEARCH_WORD_FORMS',
  bothLanguages: 'SEARCH_BOTH_LANGUAGES',
  spelling: 'SEARCH_SPELLING',
  languageNotice: 'SEARCH_LANGUAGE_NOTICE',
  filterValues: 'SEARCH_FILTER_VALUES',
  meaning: 'SEARCH_MEANING',
  matchDetails: 'SEARCH_MATCH_DETAILS',
  places: 'SEARCH_PLACES',
  dimensions: 'SEARCH_DIMENSIONS'
} as const;

describe('search config', () => {
  const savedEnv = { ...process.env };

  afterEach(() => {
    process.env = { ...savedEnv };
  });

  it('turns every smart search feature off when no flag is set', () => {
    for (const envVar of Object.values(FLAG_ENV_VARS)) delete process.env[envVar];

    const { search } = getDefaultConfig();

    for (const flag of Object.keys(FLAG_ENV_VARS)) {
      expect(search[flag as keyof typeof FLAG_ENV_VARS]).toBe(false);
    }
  });

  it.each(Object.entries(FLAG_ENV_VARS))('turns %s on only when %s is exactly "true"', (flag, envVar) => {
    process.env[envVar] = 'true';
    expect(getDefaultConfig().search[flag as keyof typeof FLAG_ENV_VARS]).toBe(true);

    process.env[envVar] = 'yes';
    expect(getDefaultConfig().search[flag as keyof typeof FLAG_ENV_VARS]).toBe(false);
  });

  it('reads the model service URL and timeout, with a short default timeout', () => {
    delete process.env.SEARCH_MODEL_SERVICE_URL;
    delete process.env.SEARCH_MODEL_TIMEOUT_MS;
    expect(getDefaultConfig().search.modelServiceUrl).toBe('');
    expect(getDefaultConfig().search.modelTimeoutMs).toBe(500);

    process.env.SEARCH_MODEL_SERVICE_URL = 'http://model-service';
    process.env.SEARCH_MODEL_TIMEOUT_MS = '800';
    expect(getDefaultConfig().search.modelServiceUrl).toBe('http://model-service');
    expect(getDefaultConfig().search.modelTimeoutMs).toBe(800);
  });

  it.each([
    ['0800', 800],
    [' 250 ', 250]
  ])('reads a timeout setting of "%s" as %d ms', (value, expected) => {
    process.env.SEARCH_MODEL_TIMEOUT_MS = value;
    expect(getDefaultConfig().search.modelTimeoutMs).toBe(expected);
  });

  it.each(['soon', '100ms', '-5', '0', '000', '1.5', ''])(
    'falls back to the default timeout when the timeout setting is "%s", which is not a whole positive number',
    (value) => {
      process.env.SEARCH_MODEL_TIMEOUT_MS = value;
      expect(getDefaultConfig().search.modelTimeoutMs).toBe(500);
    }
  );

  it('counts words as similar at 0.91 unless SEARCH_SIMILAR_WORD_THRESHOLD gives a number between 0 and 1', () => {
    delete process.env.SEARCH_SIMILAR_WORD_THRESHOLD;
    expect(getDefaultConfig().search.similarWordThreshold).toBe(0.91);
    process.env.SEARCH_SIMILAR_WORD_THRESHOLD = '0.85';
    expect(getDefaultConfig().search.similarWordThreshold).toBe(0.85);
    for (const value of ['1.5', '-0.2', 'close', '']) {
      process.env.SEARCH_SIMILAR_WORD_THRESHOLD = value;
      expect(getDefaultConfig().search.similarWordThreshold).toBe(0.91);
    }
    delete process.env.SEARCH_SIMILAR_WORD_THRESHOLD;
  });

  it('needs a score of 0.81 in English and 0.80 in Welsh for a dataset found by meaning alone, unless set', () => {
    delete process.env.SEARCH_RELATED_MIN_SCORE_EN;
    delete process.env.SEARCH_RELATED_MIN_SCORE_CY;
    expect(getDefaultConfig().search.relatedMinScoreEnglish).toBe(0.81);
    expect(getDefaultConfig().search.relatedMinScoreWelsh).toBe(0.8);

    process.env.SEARCH_RELATED_MIN_SCORE_EN = '0.83';
    process.env.SEARCH_RELATED_MIN_SCORE_CY = '0.88';
    expect(getDefaultConfig().search.relatedMinScoreEnglish).toBe(0.83);
    expect(getDefaultConfig().search.relatedMinScoreWelsh).toBe(0.88);

    for (const value of ['1.5', '-0.2', 'high', '']) {
      process.env.SEARCH_RELATED_MIN_SCORE_EN = value;
      process.env.SEARCH_RELATED_MIN_SCORE_CY = value;
      expect(getDefaultConfig().search.relatedMinScoreEnglish).toBe(0.81);
      expect(getDefaultConfig().search.relatedMinScoreWelsh).toBe(0.8);
    }
  });

  it('needs a dataset found by meaning alone to score 0.03 above the search median in both languages, unless set', () => {
    delete process.env.SEARCH_RELATED_MIN_MARGIN_EN;
    delete process.env.SEARCH_RELATED_MIN_MARGIN_CY;
    expect(getDefaultConfig().search.relatedMinMarginEnglish).toBe(0.03);
    expect(getDefaultConfig().search.relatedMinMarginWelsh).toBe(0.03);

    process.env.SEARCH_RELATED_MIN_MARGIN_EN = '0.05';
    process.env.SEARCH_RELATED_MIN_MARGIN_CY = '0.04';
    expect(getDefaultConfig().search.relatedMinMarginEnglish).toBe(0.05);
    expect(getDefaultConfig().search.relatedMinMarginWelsh).toBe(0.04);

    for (const value of ['1.5', '-0.2', 'high', '']) {
      process.env.SEARCH_RELATED_MIN_MARGIN_EN = value;
      process.env.SEARCH_RELATED_MIN_MARGIN_CY = value;
      expect(getDefaultConfig().search.relatedMinMarginEnglish).toBe(0.03);
      expect(getDefaultConfig().search.relatedMinMarginWelsh).toBe(0.03);
    }
    delete process.env.SEARCH_RELATED_MIN_MARGIN_EN;
    delete process.env.SEARCH_RELATED_MIN_MARGIN_CY;
  });

  it('keeps at most 10 datasets found by meaning unless SEARCH_RELATED_LIMIT says otherwise', () => {
    delete process.env.SEARCH_RELATED_LIMIT;
    expect(getDefaultConfig().search.relatedLimit).toBe(10);

    process.env.SEARCH_RELATED_LIMIT = '25';
    expect(getDefaultConfig().search.relatedLimit).toBe(25);

    process.env.SEARCH_RELATED_LIMIT = 'lots';
    expect(getDefaultConfig().search.relatedLimit).toBe(10);
  });

  it.each([
    ['local development', getLocalConfig],
    ['CI', getCIConfig]
  ])('turns word forms, spelling and match details on for %s, whatever the environment says', (_name, getConfig) => {
    process.env.SEARCH_WORD_FORMS = 'false';
    process.env.SEARCH_SPELLING = 'false';
    process.env.SEARCH_MATCH_DETAILS = 'false';
    expect(getConfig().search.wordForms).toBe(true);
    expect(getConfig().search.spelling).toBe(true);
    expect(getConfig().search.matchDetails).toBe(true);
  });
});
