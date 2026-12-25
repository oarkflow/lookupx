# BCL reuse example

Shows BCL configuration reuse: a `const` bound from the environment,
`column_set` / `schema_field_set` / `index_defaults` / `bulk_settings`
blocks spread into datasource and index blocks with `&block.name`, so a
shared mapping is written once.

```bash
go run ./examples/bcl-reuse
```

The program parses `config.bcl` next to it and prints the resolved
datasources and indexes. It does not connect to a database; set
`DATABASE_URL` in the environment to see the DSN interpolation resolve
(the value itself is not printed).
