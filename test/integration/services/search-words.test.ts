import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

import JSZip from 'jszip';

import { dbManager } from '../../../src/db/database-manager';
import { loadWelshWordForms } from '../../../src/services/search-words';
import { ensureWorkerDataSources } from '../../helpers/reset-database';

const FIXTURE = path.join(__dirname, '../../fixtures/search/lecsicon-fixture.txt');

// the lexicon is published as a zip holding lecsicon_cc0.txt and NOTICE.txt, so the fixtures are zipped the same way
const zipLexicon = async (dir: string, name: string, text: string | Buffer): Promise<string> => {
  const zip = new JSZip();
  zip.file('lecsicon_cc0.txt', text);
  zip.file('NOTICE.txt', 'fixture');
  const file = path.join(dir, name);
  fs.writeFileSync(file, await zip.generateAsync({ type: 'nodebuffer' }));
  return file;
};

type WordFormRow = { form: string; base: string; pos: string };

const wordForms = async (): Promise<WordFormRow[]> =>
  dbManager
    .getPublisherDataSource()
    .query('SELECT form, base, pos FROM search_word_form ORDER BY base, form, pos') as Promise<WordFormRow[]>;

describe('loading the Welsh word forms for smart search', () => {
  let dir: string;
  let fixtureZip: string;

  beforeAll(async () => {
    await ensureWorkerDataSources();
    dir = fs.mkdtempSync(path.join(os.tmpdir(), 'search-words-'));
    fixtureZip = await zipLexicon(dir, 'fixture.zip', fs.readFileSync(FIXTURE));
  });

  beforeEach(async () => {
    const ds = dbManager.getPublisherDataSource();
    await ds.query('DELETE FROM search_word_form');
    await ds.query('DELETE FROM search_source_file');
  });

  afterAll(() => {
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it('keeps nouns, proper nouns, adjectives and verbs, lower case and without accents, once each', async () => {
    const result = await loadWelshWordForms(fixtureZip, { minRows: 10 });

    expect(result).toEqual({ loaded: true, rows: 13 });
    expect(await wordForms()).toEqual([
      { form: 'chymru', base: 'cymru', pos: 'PROPN' },
      { form: 'cymru', base: 'cymru', pos: 'PROPN' },
      { form: 'gymru', base: 'cymru', pos: 'PROPN' },
      { form: 'nghymru', base: 'cymru', pos: 'PROPN' },
      { form: 'ddeintyddol', base: 'deintyddol', pos: 'ADJ' },
      { form: 'deintyddol', base: 'deintyddol', pos: 'ADJ' },
      { form: 'ddwr', base: 'dwr', pos: 'NOUN' },
      { form: 'dwr', base: 'dwr', pos: 'NOUN' },
      { form: 'gweithio', base: 'gweithio', pos: 'VERB' },
      { form: 'weithio', base: 'gweithio', pos: 'VERB' },
      { form: 'iechyd', base: 'iechyd', pos: 'NOUN' },
      { form: 'ystadegau', base: 'ystadegyn', pos: 'NOUN' },
      { form: 'ystadegyn', base: 'ystadegyn', pos: 'NOUN' }
    ]);
  });

  it('does nothing when the same file was loaded before', async () => {
    await loadWelshWordForms(fixtureZip, { minRows: 10 });
    const before = await wordForms();

    const result = await loadWelshWordForms(fixtureZip, { minRows: 10 });

    expect(result).toEqual({ loaded: false, rows: 13 });
    expect(await wordForms()).toEqual(before);
  });

  it('loads the same file again when the table no longer holds what was loaded', async () => {
    await loadWelshWordForms(fixtureZip, { minRows: 10 });
    await dbManager.getPublisherDataSource().query('DELETE FROM search_word_form');

    const result = await loadWelshWordForms(fixtureZip, { minRows: 10 });

    expect(result).toEqual({ loaded: true, rows: 13 });
    expect(await wordForms()).toHaveLength(13);
  });

  it('loads the same file again when the loading rules change', async () => {
    await loadWelshWordForms(fixtureZip, { minRows: 10, rulesVersion: 1 });

    const result = await loadWelshWordForms(fixtureZip, { minRows: 10, rulesVersion: 2 });

    expect(result).toEqual({ loaded: true, rows: 13 });
    const [source] = await dbManager
      .getPublisherDataSource()
      .query(`SELECT rules_version FROM search_source_file WHERE name = 'welsh-word-forms'`);
    expect(source.rules_version).toBe(2);
  });

  it('replaces every word form when the file changes', async () => {
    await loadWelshWordForms(fixtureZip, { minRows: 10 });
    const changed = await zipLexicon(dir, 'changed.zip', 'tai\tty\tNOUN\t\nty\tty\tNOUN\t\n');

    const result = await loadWelshWordForms(changed, { minRows: 2 });

    expect(result).toEqual({ loaded: true, rows: 2 });
    expect(await wordForms()).toEqual([
      { form: 'tai', base: 'ty', pos: 'NOUN' },
      { form: 'ty', base: 'ty', pos: 'NOUN' }
    ]);
  });

  it('fails and keeps the word forms already loaded when a file has too few usable rows', async () => {
    await loadWelshWordForms(fixtureZip, { minRows: 10 });
    const before = await wordForms();
    const tooSmall = await zipLexicon(dir, 'too-small.zip', 'tai\tty\tNOUN\t\n');

    await expect(loadWelshWordForms(tooSmall, { minRows: 10 })).rejects.toThrow(/only 1 usable word forms/i);
    expect(await wordForms()).toEqual(before);
  });

  it('fails when the zip has no lexicon file in it', async () => {
    const zip = new JSZip();
    zip.file('something-else.txt', 'tai\tty\tNOUN\t\n');
    const wrong = path.join(dir, 'wrong.zip');
    fs.writeFileSync(wrong, await zip.generateAsync({ type: 'nodebuffer' }));

    await expect(loadWelshWordForms(wrong, { minRows: 1 })).rejects.toThrow(/lecsicon_cc0\.txt/);
  });
});
