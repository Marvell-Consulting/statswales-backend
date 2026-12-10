import fs from 'node:fs';
import path from 'node:path';

import JSZip from 'jszip';

export const LEXICON_FIXTURE = path.join(__dirname, '../fixtures/search/lecsicon-fixture.txt');
export const ENGLISH_WORDS_FIXTURE = path.join(__dirname, '../fixtures/search/english-words-fixture.txt');

// the lexicon is published as a zip holding lecsicon_cc0.txt and NOTICE.txt, so the fixtures are zipped the same way
export const zipLexicon = async (dir: string, name: string, text: string | Buffer): Promise<string> => {
  const zip = new JSZip();
  zip.file('lecsicon_cc0.txt', text);
  zip.file('NOTICE.txt', 'fixture');
  const file = path.join(dir, name);
  fs.writeFileSync(file, await zip.generateAsync({ type: 'nodebuffer' }));
  return file;
};
