# Smart search word lists

## Bangor Welsh Lexicon

`lecsicon_cc0.zip` is the Bangor Welsh Lexicon (Lecsicon Cymraeg Bangor), version 25.03, released by the Language Technologies Unit, Bangor University.

- Source: https://github.com/techiaith/lecsicon-cymraeg-bangor, file `lecsicon_cc0.zip` at commit `085fa7e`
- DOI: https://doi.org/10.5281/zenodo.5211667
- Licence: CC0 1.0 (https://creativecommons.org/publicdomain/zero/1.0/). The zip's `NOTICE.txt` has the full notice.
- SHA-256: `d8719d81279775aad0832eb5b8a93645b7d49176250d34b648e064c06f043a0e`

Uses Lecsicon Cymraeg Bangor, released by the Language Technologies Unit, Bangor University.

The lexicon is provided as is, with no warranty, and may contain errors and gaps. Bangor University and the unit don't endorse StatsWales or this service.

`npm run search:load-words` loads its nouns, proper nouns, adjectives and verbs into the `search_word_form` table, so a smart search for one form of a Welsh word can find the others, for example "nghymru" finding "Cymru".

To update it, replace the zip, then change `WELSH_LEXICON_SHA256` in `src/services/search-words.ts` and the details above. The load command loads a changed file on its next run.

## British English word list

`esdb_en_gb_60.txt` is a British English word list from the English Speller Database (previously SCOWL), by Kevin Atkinson, release `rel-2026.02.25`.

- Source: https://github.com/en-wl/wordlist at tag `rel-2026.02.25`, commit `7e99eda`
- Licence: a permissive licence that lets the list be used, changed and shared, as long as the copyright notice goes with it. `esdb_COPYRIGHT.txt` is the release's full copyright file. For a generated word list of size 80 or under without Australian English, only the notice before the first `===` applies.
- SHA-256: `965bd9d8544dd31593a3de2d28b0a67257458b4845f9180716078a42c2ddb03e`

It was made with the database's own script, using Python 3 and SQLite, from the root of that release:

```sh
python3 combine.py create-db scowl.db
python3 scowl --db scowl.db word-list 60 B,Z 1 --deaccent > esdb_en_gb_60.txt
```

That is size 60, the size the project has checked for errors, with British spellings in both -ise and -ize forms, no Australian English and accents taken off.

`npm run search:load-words` loads the words made only of letters into the `search_english_word` table. Smart search's spelling correction never changes a word in the list.

To update it, make the new list the same way, then change `ENGLISH_WORDS_SHA256` in `src/services/search-words.ts`, `esdb_COPYRIGHT.txt` and the details above. The load command loads a changed file on its next run.
