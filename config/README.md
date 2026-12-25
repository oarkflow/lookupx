# Configuration

`lookupx.bcl` in this directory is the generic example configuration loaded
by default (`lookupx serve`). It defines two indexes — `products` and
`articles` — with no datasource attached, so the server starts cleanly and
documents can be added through the API or web console.

- Secrets come from the environment only (see `../.env.example`). There is
  no built-in fallback credential; never commit a real DSN or API key.
- To load from SQL or files, uncomment a datasource block in
  `lookupx.bcl`, reference it from its index, and set the DSN environment
  variable. See `../docs/config.md` for the full reference, including
  keyset-paged imports (`seq_column` + `page_size`) for large tables.
- Start without any configured indexes: `lookupx serve -config ""`.
