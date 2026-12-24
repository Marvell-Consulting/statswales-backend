# Welsh local authority reference data

- `local-authorities.csv` is the standard list: the Wales total and the 22 councils, each with its code, English and
  Welsh name, order, StatsWales 2 code and the date the code is valid from.
- `local-authority-mapping.csv` lists the code and English label pairs found in published datasets, and the standard
  code each one stands for. `only_for_dataset` is set where a pair means that council in one dataset only.

Names and codes are from the ONS Code History Database, June 2026, used under the
[Open Government Licence v3.0](https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/). The mapping
was made from the published datasets on 23 December 2026. Its labels are kept as published, spelling mistakes included.

**25 mapping rows, those with confidence `medium`, still need a person to check them.**

After changing either file, run `npm run seed:local-authorities`. The tables are made to match the files, so a row
removed here is removed from the database.

The mapping is applied when filter values are copied for search (`search_filter_value.standard_code`), so after changing
it, also run `npm run search:backfill-filter-values`. `npm run search:report-local-authorities` lists the columns of
council codes that hold all 22 councils, some of them, or none because a code disagrees with its label.
