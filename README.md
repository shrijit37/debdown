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
with every `magnet:` in `uris` given a `ws=` web seed pointing at this server:

```
magnet:?xt=urn:btih:<hash>&tr=...&ws=https%3A%2F%2Fdl.shrijit.tech%2Fws%2F<hash>%2F
```

Hydra's libtorrent bridge calls `lt::parse_magnet_uri()` and passes the result
to `add_torrent()` unchanged, so it still sees a supported `magnet:` link (and
lists the download option) but fetches every piece from
`GET /ws/:infohash/<filename>` on this server instead of public peers. That
endpoint supports HTTP Range requests, which is what libtorrent web seeds use.
A direct streaming URL is also exposed as `forwarderUris` for non-Hydra clients.

The upstream response is cached for `JSON_CACHE_TTL_MS` (default 5 minutes) and
a stale copy is served if the upstream is unreachable. `SOURCE_JSON_URL` and
`JSON_BASE_URL` are configurable.

Because the catalog content changed, remove and re-add the source in Hydra so
it re-fetches the new magnets.

`GET /healthz` returns a JSON health check.

## Behavior

- Progressive streaming: the response starts as soon as torrent metadata is
  resolved; pieces are fetched from peers sequentially while bytes are piped to
  the client. `Range` requests are supported for seeking.
- Zero retention: pieces are held in an ephemeral container-local cache
  (`/cache/<infohash>`), never a mounted volume, and the directory is deleted
  as soon as the last consumer disconnects. This supports multi-gigabyte
  torrents without exhausting RAM.
- Shared, refcounted torrents: simultaneous requests for the same infohash
  share one download.
- Limits: global concurrency, per-IP concurrency, per-IP request rate, maximum
  torrent size, metadata timeout, stall timeout and hard maximum duration.
  See `.env.example` for all knobs.

## Deploy

Deployed on Coolify from GitHub with the included Dockerfile. Coolify handles
the domain (`dl.shrijit.tech`) and TLS termination via its Traefik proxy.
