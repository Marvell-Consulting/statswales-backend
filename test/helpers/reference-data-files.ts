import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';

import { MAPPING_FILE, PLACES_FILE, REFERENCE_DATA_DIR } from '../../src/services/reference-places';

type Edit = (lines: string[]) => string[];

const created: string[] = [];

// Copies the shipped reference data to a temporary folder, with each file's lines (header first) changed as asked.
export function copyReferenceData(edits: { places?: Edit; mappings?: Edit } = {}): string {
  const dir = mkdtempSync(path.join(tmpdir(), 'reference-places-'));
  created.push(dir);

  const files: [string, Edit | undefined][] = [
    [PLACES_FILE, edits.places],
    [MAPPING_FILE, edits.mappings]
  ];
  for (const [file, edit] of files) {
    const lines = readFileSync(path.join(REFERENCE_DATA_DIR, file), 'utf-8').trimEnd().split('\n');
    writeFileSync(path.join(dir, file), `${(edit ? edit(lines) : lines).join('\n')}\n`);
  }
  return dir;
}

export function removeReferenceDataCopies(): void {
  created.splice(0).forEach((dir) => rmSync(dir, { recursive: true, force: true }));
}

// Swaps one whole line for another, and fails if the line isn't there, so a test can't pass by changing nothing.
export function replaceLine(from: string, to: string): Edit {
  return (lines) => {
    if (!lines.includes(from)) throw new Error(`Line not found: ${from}`);
    return lines.map((line) => (line === from ? to : line));
  };
}
