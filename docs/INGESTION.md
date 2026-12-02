# Phase 1 URL ingestion

## Scope and operation

Phase 1 accepts one explicitly supplied URL per operation. A source is one registered URL; one-time submissions create documents without a source. Astra does not follow links, crawl sitemaps, process PDFs, render JavaScript, or fetch canonical URLs. Submitted work returns an ingestion run ID immediately. The run is processed in the background and can be tracked in the Sources page or through `GET /api/ingestions/{run_id}`.

The pipeline validates the URL, fetches the page, extracts text and metadata, normalizes the content, chunks it, and persists the document and chunks in SQLite. BeautifulSoup with lxml is used for tolerant HTML parsing. Headings, paragraphs, lists, tables, and fenced code blocks are represented as plain text. The UI renders this data as text and never interprets it as HTML.

## URL security and fetch behavior

Only HTTP(S) URLs without credentials and on an allowed port are accepted. Literal IPs and local/single-label hostnames are rejected. At fetch time, every DNS result must be globally routable. Connections are pinned to a validated address while retaining the original hostname for the HTTP Host header, TLS SNI, and certificate checks. Redirects are handled manually and each destination is revalidated. These protections cannot be disabled by configuration.

Responses are read as a stream and limited in memory by the decompressed byte count. Only HTML, XHTML, and plain text are accepted. Astra sends a fixed configurable User-Agent, does not send cookies or caller-provided headers, and does not write fetched response bytes to files. Fetch errors are persisted as stable error codes and safe messages; the API does not expose resolved addresses.

The `normalized_url` identity lowercases scheme and host, removes fragments and default ports, removes the trailing slash from the root path, drops `utm_*`, `fbclid`, and `gclid` query parameters, and sorts the remaining query pairs. A canonical URL is retained only when it passes syntax validation and has the same host as the final URL.

## Persistence and run behavior

SQLite migrations run at startup. Existing Phase 0 databases are upgraded in place; migration errors stop startup. Foreign keys, WAL mode, and a busy timeout are enabled for SQLite. A failed run leaves an existing document and its chunks unchanged. Re-ingesting the same URL with the same content updates only its retrieval time; changed content replaces chunks transactionally and increments the document version. Matching content at another URL is reported as an unchanged duplicate.

The active ingestion limit defaults to two. Submitting a URL with an active run returns a conflict containing the existing run ID. Pending/running rows left by a previous process are finalized as interrupted on startup. A source delete preserves documents by default; the API supports explicit deletion of those documents.

## Ingestion settings

All settings below are optional and have safe defaults in `.env.example`. The `ASTRA_` ingestion settings are passed into the backend by Compose. Values are validated when settings load.

| Variable                              |                                                   Default | Accepted range / behavior                                               |
| ------------------------------------- | --------------------------------------------------------: | ----------------------------------------------------------------------- |
| `ASTRA_FETCH_CONNECT_TIMEOUT_SECONDS` |                                                       `3` | Greater than 0, at most 30 seconds                                      |
| `ASTRA_FETCH_TOTAL_TIMEOUT_SECONDS`   |                                                      `20` | Greater than 0, at most 120 seconds                                     |
| `ASTRA_MAX_RESPONSE_BYTES`            |                                                 `5000000` | Greater than 0, at most 50,000,000 decompressed bytes                   |
| `ASTRA_MAX_REDIRECTS`                 |                                                       `5` | 0–10                                                                    |
| `ASTRA_ALLOWED_PORTS`                 |                                                  `80,443` | Comma-separated ports from 1 to 65535; URL safety checks remain enabled |
| `ASTRA_INGESTION_USER_AGENT`          | `AstraKnowledgeEngine/0.1.0 (+local knowledge ingestion)` | Non-empty, at most 256 characters                                       |
| `ASTRA_INGESTION_CONCURRENCY`         |                                                       `2` | 1–16 concurrent runs                                                    |
| `ASTRA_MAX_URL_LENGTH`                |                                                    `2048` | 1–8192 characters                                                       |
| `ASTRA_CHUNK_SIZE`                    |                                                    `1200` | 1–20,000 characters                                                     |
| `ASTRA_CHUNK_OVERLAP`                 |                                                     `150` | 0–10,000 and strictly less than chunk size                              |
| `ASTRA_MAX_CONTENT_CHARS`             |                                                 `2000000` | 1–20,000,000 characters                                                 |

Chunk boundaries prefer headings and paragraphs, then sentences; oversized sentences can be split as a last resort. Fenced code blocks are preserved unless the block itself exceeds the configured chunk size. `token_estimate` is only a cheap character-based estimate, not a tokenizer result.

## Known limitations and later work

Phase 1 does not consult `robots.txt` and does not implement per-domain rate limiting. Its politeness measures are limited to explicit single-URL requests and the global concurrency cap. These controls should be considered for a later phase. Embeddings, Qdrant indexing, semantic search, RAG, and chat are not part of this phase.
