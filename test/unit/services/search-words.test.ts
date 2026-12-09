import crypto from 'node:crypto';
import fs from 'node:fs';

import {
  WELSH_LEXICON_PATH,
  WELSH_LEXICON_SHA256,
  readWelshLexicon,
  parseWelshLexicon
} from '../../../src/services/search-words';

describe('the Welsh lexicon file', () => {
  it('is the copy recorded in src/resources/search/README.md', () => {
    const sha256 = crypto.createHash('sha256').update(fs.readFileSync(WELSH_LEXICON_PATH)).digest('hex');
    expect(sha256).toBe(WELSH_LEXICON_SHA256);
  });

  it('gives about half a million nouns, proper nouns, adjectives and verbs', async () => {
    const rows = parseWelshLexicon(await readWelshLexicon(WELSH_LEXICON_PATH));
    expect(rows.length).toBeGreaterThan(400_000);
  });
});

describe('parseWelshLexicon', () => {
  it('reads form, base and part of speech from tab-separated lines, skipping a byte order mark', () => {
    expect(parseWelshLexicon(`${String.fromCharCode(0xfeff)}Gymru\tCymru\tPROPN\tMutation=SM\r\n`)).toEqual([
      { form: 'Gymru', base: 'Cymru', pos: 'PROPN' }
    ]);
  });

  it('keeps only nouns, proper nouns, adjectives and verbs', () => {
    const text = ['a\ta\tCONJ\t', 'tai\tty\tNOUN\t', 'yn\tyn\tADP\t', 'mawr\tmawr\tADJ\t', 'mynd\tmynd\tVERB\t'].join(
      '\n'
    );
    expect(parseWelshLexicon(text).map((row) => row.form)).toEqual(['tai', 'mawr', 'mynd']);
  });

  it('skips blank and short lines', () => {
    expect(parseWelshLexicon('\n\ntai\tty\n\n')).toEqual([]);
  });
});
