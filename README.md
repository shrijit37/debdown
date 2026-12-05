# debdown

Zero-retention magnet → HTTP streaming forwarder. Give it a magnet link (or an
info hash) and it downloads the torrent into a RAM-backed cache with
**libtorrent**, then streams the file straight to the HTTP response with byte
range (seek) support. Payload bytes live only in the container's tmpfs; they are
released when the download finishes, is aborted, or the cache budget rolls over.

The HTTP API and streaming are Go; libtorrent is reached through a small C++
cgo shim (`internal/engine`). The old Node/WebTorrent implementation is kept as
`server.js` for reference and is not part of the image.

## Endpoints

```
GET /rutrackerlinux-ws.json   catalog with magnets rewritten to use this server as a web seed
GET /ws/<infohash>/<file>     BEP 19 web-seed endpoint (Range requests, progressive)
GET /<urlEncodedMagnet>       stream the largest file of a magnet
GET /?magnet=<magnet>         same, query-string form
GET /healthz | /debug         liveness and in-memory status
```

`/rutrackerlinux-ws.json` fetches `SOURCE_JSON_URL`, appends
`ws=<WS_BASE_URL>/ws/<hash>/` to every magnet, lowercases uppercase hashes, and
adds a `forwarderUris` array. The catalog itself is served from `JSON_BASE_URL`
(behind Cloudflare), while the data plane in `ws=` points at `WS_BASE_URL`
(direct to the VPS) so large payloads bypass the CDN.

## How streaming works

- One torrent is active at a time (`MAX_CONCURRENCY=1`). A request for a
  different torrent while a download is live gets `409`, so a scanner cannot
  evict the real download.
- Metadata (piece hashes, ~KBs) is cached in process for the lifetime of the
  session. Payload pieces go to `CACHE_ROOT` (tmpfs).
- Only the requested range plus one look-ahead piece is prioritised, capped by
  `PREFETCH_PIECES` and `MAX_CACHE_BYTES`, so a 16 MiB request cannot pull
  hundreds of MiB.
- Every tracker in the magnet is scraped out-of-band (BEP 15 UDP and HTTP) in
  parallel and the returned peers are dialed immediately, starting *before* the
  metadata wait; libtorrent alone can sit on a stale peer list for a minute or
  more on a cold torrent. The scrape repeats while the torrent is active.
- Outgoing handshakes are pinned to MSE/PE because most healthy peers in the
  target swarm reject plaintext. uTP is enabled in direct mode (`PROXY_URL=none`)
  and disabled when an HTTP CONNECT proxy is configured, since uTP is UDP and
  would bypass the proxy.
- Streaming a file larger than the cache stays bounded: once the verified
  download passes `MAX_CACHE_BYTES`, pieces more than `EVICT_KEEP_BEHIND_PIECES`
  behind the read head are punched out of the tmpfs file with
  `fallocate(PUNCH_HOLE)`. A backward seek into a punched region triggers a
  recheck so those pieces are downloaded again. Verified end-to-end: an
  eviction-limited stream is byte-identical to an unlimited one.
- The janitor drops the session when the verified download exceeds
  `MAX_CACHE_BYTES` or the torrent has been idle for `WEBSEED_IDLE_TTL_MS`.
  Dropping the session removes the cache directory: nothing is retained.

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `PORT` | `3100` | HTTP listen port |
| `CACHE_ROOT` | `/cache` | tmpfs path for in-flight pieces |
| `MAX_CACHE_BYTES` | `5368709120` | drop the session after this much verified data |
| `PREFETCH_PIECES` | `24` | download-ahead window, in pieces |
| `EVICT_KEEP_BEHIND_PIECES` | `32` | pieces kept behind the read head before hole-punching |
| `IMMEDIATE_PIECES` | `16` | pieces given zero deadline delay |
| `MAX_CONCURRENCY` | `1` | simultaneous direct downloads |
| `PER_IP_LIMIT` | `2` | simultaneous direct downloads per IP |
| `RATE_LIMIT_PER_MIN` | `30` | direct requests per IP per minute |
| `MAX_WEBSEED_CONNS` | `24` | simultaneous web-seed range requests |
| `WEBSEED_PER_IP` | `16` | simultaneous web-seed ranges per IP |
| `MAX_SIZE_BYTES` | `32212254720` | reject larger torrents (direct mode) |
| `METADATA_TIMEOUT_MS` | `30000` | wait for magnet metadata |
| `PIECE_TIMEOUT_MS` | `90000` | wait for one piece while streaming |
| `WEBSEED_IDLE_TTL_MS` | `600000` | idle session lifetime |
| `MAX_CONNS` | `1000` | libtorrent connection limit |
| `TORRENT_LISTEN_PORT` | `6881` | libtorrent TCP listen port |
| `PROXY_URL` | `none` | HTTP CONNECT proxy for peer/tracker TCP; `none` = direct |
| `WS_BASE_URL` | value of `JSON_BASE_URL` | data-plane base for `ws=` |
| `JSON_BASE_URL` | `https://dl.shrijit.tech` | control-plane base for `forwarderUris` |
| `SOURCE_JSON_URL` | `https://wkeynhk.online/rutrackerlinux.json` | upstream catalog |
| `TRACKERS` | built-in list | extra announce URLs appended to every magnet |
| `ROTATE_INTERVAL_MS` | `10000` | cache janitor interval |

## Build and run

```sh
docker build -t debdown .
docker run --rm -p 3100:3100 \
  --tmpfs /cache:rw,noexec,nosuid,size=8g \
  -e WS_BASE_URL=https://dl2.example.com \
  debdown
```

The image is a two-stage Alpine build: Go + `libtorrent-rasterbar-dev` to compile
the cgo shim, then `libtorrent-rasterbar` at runtime.
