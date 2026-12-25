# HTTP server walkthrough

Start the server with the generic example config (products + articles
indexes), then run the curl script against it.

```bash
cp .env.example .env        # set LOOKUPX_SESSION_SECRET and LOOKUPX_API_KEY
chmod 600 .env
go run ./cmd/lookupx serve -addr 127.0.0.1:8089
```

In another terminal, from the repository root:

```bash
LOOKUPX_API_KEY=<the key from your .env> ./examples/http_server/curl.sh
```

The script lists indexes, upserts two product documents, searches them,
and prints index stats. The web console is at <http://127.0.0.1:8089/>.
See `docs/http-api.md` for the full API.
