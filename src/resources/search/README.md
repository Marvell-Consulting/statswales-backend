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
