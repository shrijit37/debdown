# debdown

Zero-retention magnet → HTTP streaming forwarder. Give it a magnet link, it
downloads the torrent into RAM with WebTorrent and streams the file straight to
the HTTP response with byte-range (seek) support. Nothing is written to disk and
the in-memory chunks are released when the response finishes or is aborted.

## API

```
GET /<url-encoded-magnet>
GET /?magnet=<url-encoded-magnet>
```

Optional query parameter `?file=<index>` selects a file from a multi-file
torrent (default: largest file).

Example:

```
https://dl.shrijit.tech/magnet%3A%3Fxt%3Durn%3Abtih%3A0123456789abcdef0123456789abcdef01234567
```

### Catalog endpoint

`GET /json` fetches `https://wkeynhk.online/rutrackerlinux.json` and returns it
with an extra `forwarderUris` field on every download containing the equivalent
`https://dl.shrijit.tech/<url-encoded-magnet>` streaming URLs.

The original `magnet:` links are deliberately kept in `uris`: Hydra only lists
links from a fixed hoster whitelist and ignores plain HTTP URLs, so replacing
the magnets would make the source show zero download options. Hydra uses the
original magnets; `forwarderUris` is for clients/scripts that want the HTTP
stream. The upstream response is cached for `JSON_CACHE_TTL_MS` (default 5
minutes) and a stale copy is served if the upstream is unreachable.
`SOURCE_JSON_URL` and `JSON_BASE_URL` are configurable.

`GET /healthz` returns a JSON health check.

## Behavior

- Progressive streaming: the response starts as soon as torrent metadata is
  resolved; pieces are fetched from peers sequentially while bytes are piped to
  the client. `Range` requests are supported for seeking.
- Zero retention: chunks live only in `memory-chunk-store`; the torrent is
  destroyed as soon as the last consumer disconnects.
- Shared, refcounted torrents: simultaneous requests for the same infohash
  share one download.
- Limits: global concurrency, per-IP concurrency, per-IP request rate, maximum
  torrent size, metadata timeout, stall timeout and hard maximum duration.
  See `.env.example` for all knobs.

## Deploy

Deployed on Coolify from GitHub with the included Dockerfile. Coolify handles
the domain (`dl.shrijit.tech`) and TLS termination via its Traefik proxy.
