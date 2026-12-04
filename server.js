import express from 'express'
import { rateLimit } from 'express-rate-limit'
import WebTorrent from 'webtorrent'
import net from 'node:net'
import { Duplex } from 'node:stream'
import fs from 'node:fs/promises'
import path from 'node:path'
import { randomUUID } from 'node:crypto'

// ---------------------------------------------------------------------------
// Config (all overridable via Coolify environment variables)
// ---------------------------------------------------------------------------
const num = (name, fallback) => {
  const value = Number(process.env[name])
  return Number.isFinite(value) && value > 0 ? value : fallback
}

const CONFIG = {
  PORT: num('PORT', 3000),
  MAX_CONCURRENCY: num('MAX_CONCURRENCY', 3),
  PER_IP_LIMIT: num('PER_IP_LIMIT', 2),
  RATE_LIMIT_PER_MIN: num('RATE_LIMIT_PER_MIN', 30),
  MAX_SIZE_BYTES: num('MAX_SIZE_BYTES', 30 * 1024 * 1024 * 1024),
  CACHE_ROOT: process.env.CACHE_ROOT || '/cache',
  WEBSEED_IDLE_TTL_MS: num('WEBSEED_IDLE_TTL_MS', 10 * 60_000),
  MAX_CACHE_BYTES: num('MAX_CACHE_BYTES', 25 * 1024 * 1024 * 1024),
  METADATA_TIMEOUT_MS: num('METADATA_TIMEOUT_MS', 30_000),
  STALL_TIMEOUT_MS: num('STALL_TIMEOUT_MS', 120_000),
  MAX_DURATION_MS: num('MAX_DURATION_MS', 4 * 60 * 60_000),
  MAX_CONNS: num('MAX_CONNS', 1000),
  PREFETCH_PIECES: num('PREFETCH_PIECES', 64),
  TRACKERS: (process.env.TRACKERS || [
    'udp://tracker.opentrackr.org:1337/announce',
    'udp://open.stealth.si:80/announce',
    'udp://tracker.torrent.eu.org:451/announce',
    'udp://tracker.dler.org:6969/announce',
    'udp://exodus.desync.com:6969/announce',
    'udp://tracker.leechers-paradise.org:6969/announce',
    'udp://tracker.coppersurfer.tk:6969/announce',
    'udp://p4p.arenabg.com:1337/announce',
    'udp://tracker.internetwarriors.net:1337/announce',
    'http://bt4.t-ru.org/ann?magnet',
    'wss://tracker.openwebtorrent.com',
    'wss://tracker.btorrent.xyz',
    'wss://tracker.webtorrent.dev',
    'wss://tracker.files.fm:7073/announce'
  ].join(',')).split(',').map(s => s.trim()).filter(Boolean),
  SOURCE_JSON_URL: process.env.SOURCE_JSON_URL || 'https://wkeynhk.online/rutrackerlinux.json',
  JSON_BASE_URL: (process.env.JSON_BASE_URL || 'https://dl.shrijit.tech').replace(/\/+$/, ''),
  JSON_CACHE_TTL_MS: num('JSON_CACHE_TTL_MS', 300_000),
  PROXY_URL: process.env.PROXY_URL || ''
}

// WebTorrent opens raw TCP peer sockets via net.connect({host, port}). Tunnel
// those through the host's rotating HTTP CONNECT proxy so every peer connection
// leaves from a different public egress IP. Node's HTTP stack uses
// net.createConnection (a separate reference), so it is not affected.
class ProxyTunnelSocket extends Duplex {
  constructor (proxy, host, port) {
    super()
    this._proxy = net.createConnection({ host: proxy.hostname, port: Number(proxy.port) || 80 })
    this._ready = false
    this._pending = []
    this._header = Buffer.alloc(0)
    this._proxy.on('connect', () => {
      this._proxy.write(`CONNECT ${host}:${port} HTTP/1.1\r\nHost: ${host}:${port}\r\n\r\n`)
      this.emit('connect')
    })
    this._proxy.on('data', chunk => {
      if (!this._ready) {
        this._header = Buffer.concat([this._header, chunk])
        const end = this._header.indexOf('\r\n\r\n')
        if (end === -1) return
        const status = this._header.subarray(0, end).toString().split('\r\n')[0]
        if (!/^HTTP\/1\.[01] 200/.test(status)) {
          this.destroy(new Error(`proxy CONNECT failed: ${status}`))
          return
        }
        const rest = this._header.subarray(end + 4)
        this._header = Buffer.alloc(0)
        this._ready = true
        if (rest.length) this.push(rest)
        for (const [data, cb] of this._pending.splice(0)) this._proxy.write(data, cb)
        return
      }
      this.push(chunk)
    })
    this._proxy.on('error', err => this.destroy(err))
    this._proxy.on('close', () => this.push(null))
    this.once('finish', () => this._proxy.end())
  }

  _write (chunk, encoding, cb) {
    if (this._ready) this._proxy.write(chunk, cb)
    else this._pending.push([chunk, cb])
  }

  _read () {}

  setTimeout (ms, cb) { this._proxy.setTimeout(ms, cb); return this }
  setNoDelay (value) { this._proxy.setNoDelay(value); return this }
  setKeepAlive (enable, ms) { this._proxy.setKeepAlive(enable, ms); return this }
  get remoteAddress () { return this._proxy.remoteAddress }
  get remotePort () { return this._proxy.remotePort }
  destroy (err) {
    if (err) this.emit('error', err)
    try { this._proxy.destroy() } catch { /* ignore */ }
    return super.destroy()
  }
}

if (CONFIG.PROXY_URL) {
  const proxy = new URL(CONFIG.PROXY_URL)
  const originalConnect = net.connect
  net.connect = (opts, connectListener) => {
    if (opts && typeof opts === 'object' && opts.host && opts.port) {
      const socket = new ProxyTunnelSocket(proxy, opts.host, opts.port)
      if (connectListener) socket.once('connect', connectListener)
      return socket
    }
    return originalConnect(opts, connectListener)
  }
  console.log(`peer egress via CONNECT proxy ${proxy.hostname}:${proxy.port}`)
}

// ---------------------------------------------------------------------------
// WebTorrent client (single shared client = warm DHT, fast magnet resolution)
// ---------------------------------------------------------------------------
const CLIENT_OPTS = {
  maxConns: CONFIG.MAX_CONNS,
  // uTP sockets cannot be bound to a chosen local address; TCP can.
  utp: false,
  dht: true,
  lsd: true,
  utPex: true,
  natUpnp: false,
  natPmp: false
}
const client = new WebTorrent(CLIENT_OPTS)
/** infoHash -> original catalog magnet (with its trackers), for fast metadata in /ws */
const magnetByHash = new Map()
client.on('error', err => console.error('[webtorrent] client error:', err?.message || err))

/** infoHash -> { torrent, refs, error } — refcounted so parallel requests for
 *  the same torrent share one download; the torrent is destroyed at refs 0. */
const torrents = new Map()

function cachedBytes () {
  let total = 0
  for (const entry of torrents.values()) total += entry.torrent?.length || 0
  return total
}

function evictIdleTorrents () {
  for (const [hash, entry] of [...torrents]) {
    if (cachedBytes() <= CONFIG.MAX_CACHE_BYTES) break
    if (entry.refs > 0) continue
    clearTimeout(entry.idleTimer)
    torrents.delete(hash)
    try { entry.torrent?.destroy() } catch { /* already gone */ }
    fs.rm(path.join(CONFIG.CACHE_ROOT, hash), { recursive: true, force: true }).catch(() => {})
  }
}

let activeCount = 0
const perIp = new Map()

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------
function parseMagnet (input) {
  try {
    let magnet = String(input).trim()
    if (!magnet.startsWith('magnet:')) magnet = decodeURIComponent(magnet)
    if (!magnet.startsWith('magnet:?')) return null
    const params = new URLSearchParams(magnet.slice('magnet:?'.length))
    const xt = params.get('xt') || ''
    const match = /^urn:btih:([a-fA-F0-9]{40}|[a-fA-F0-9]{64})$/.exec(xt)
    if (!match) return null
    return { magnet, infoHash: match[1].toLowerCase() }
  } catch {
    return null
  }
}

function withTrackers (magnet) {
  const extra = CONFIG.TRACKERS.map(t => `tr=${encodeURIComponent(t)}`).join('&')
  return extra ? `${magnet}&${extra}` : magnet
}

function parseRange (header, size) {
  if (!header) return { start: 0, end: size - 1 }
  const match = /^bytes=(\d*)-(\d*)$/.exec(header.trim())
  if (!match || (!match[1] && !match[2])) return { invalid: true }
  let start
  let end
  if (!match[1]) {
    const suffix = Number(match[2])
    if (!Number.isFinite(suffix) || suffix <= 0) return { invalid: true }
    start = Math.max(0, size - suffix)
    end = size - 1
  } else {
    start = Number(match[1])
    end = match[2] === '' ? size - 1 : Number(match[2])
    if (!Number.isFinite(start) || !Number.isFinite(end) || start >= size || start > end) {
      return { invalid: true, unsatisfiable: true }
    }
    end = Math.min(end, size - 1)
  }
  return { start, end }
}

function waitForMetadata (torrent, entry, timeoutMs) {
  if (torrent.ready) return Promise.resolve()
  if (entry.error) return Promise.reject(entry.error)

  return new Promise((resolve, reject) => {
    let settled = false
    const timer = setTimeout(() => finish(new Error('Timed out resolving magnet metadata')), timeoutMs)
    const onReady = () => finish()
    const onError = err => finish(err || new Error('Torrent error'))
    function finish (err) {
      if (settled) return
      settled = true
      clearTimeout(timer)
      torrent.off('ready', onReady)
      torrent.off('error', onError)
      err ? reject(err) : resolve()
    }
    torrent.once('ready', onReady)
    torrent.once('error', onError)
  })
}

function chooseFile (torrent, requestedIndex, preferredName) {
  const files = torrent.files.filter(f => f.length > 0)
  if (!files.length) return null
  if (preferredName) {
    const wanted = String(preferredName).toLowerCase().split('/').pop()
    const match = files.find(f =>
      String(f.name).toLowerCase() === wanted ||
      String(f.path).toLowerCase().split('/').pop() === wanted
    )
    if (match) return match
  }
  if (requestedIndex !== undefined) {
    const index = Number(requestedIndex)
    if (Number.isInteger(index) && files[index]) return files[index]
    return null
  }
  return files.reduce((a, b) => (b.length > a.length ? b : a))
}

function safeFilename (name) {
  return String(name).replace(/[\r\n"\\]/g, '_').slice(0, 200)
}

// ---------------------------------------------------------------------------
// /json source proxy: serve the upstream catalog with its original magnet links
// (required for Hydra to list download options) plus `forwarderUris` containing
// the equivalent dl.shrijit.tech streaming URLs for each download.
// ---------------------------------------------------------------------------
let jsonCache = { body: null, etag: null, fetchedAt: 0 }

function forwarderUrl (magnet) {
  return `${CONFIG.JSON_BASE_URL}/${encodeURIComponent(magnet)}`
}

// Hydra's libtorrent bridge calls lt::parse_magnet_uri() and passes the result
// to add_torrent() unchanged, so a `ws=` parameter becomes a web seed and all
// pieces are fetched from this server instead of public peers.
function webSeedMagnet (magnet) {
  const parsed = parseMagnet(magnet)
  if (!parsed) return magnet
  magnetByHash.set(parsed.infoHash, magnet)
  const seed = `${CONFIG.JSON_BASE_URL}/ws/${parsed.infoHash}/`
  return `${magnet}&ws=${encodeURIComponent(seed)}`
}

// Hydra only lists links from a fixed hoster whitelist (magnet: + a few
// sites) and ignores plain HTTP links. So `uris` must keep the original
// magnets; the forwarder URLs are exposed in a separate field instead.
function rewriteMagnets (value) {
  if (Array.isArray(value)) return value.map(rewriteMagnets)
  if (value && typeof value === 'object') {
    const out = {}
    for (const [key, item] of Object.entries(value)) out[key] = rewriteMagnets(item)
    if (Array.isArray(value.uris)) {
      const magnets = value.uris.filter(uri => typeof uri === 'string' && uri.startsWith('magnet:?'))
      if (magnets.length) {
        // Keep the magnet scheme (Hydra lists it) but point its web seed here.
        out.uris = value.uris.map(uri =>
          typeof uri === 'string' && uri.startsWith('magnet:?') ? webSeedMagnet(uri) : uri
        )
        out.forwarderUris = magnets.map(forwarderUrl)
      }
    }
    return out
  }
  return value
}

async function fetchJsonSource () {
  const response = await fetch(CONFIG.SOURCE_JSON_URL, {
    headers: jsonCache.etag ? { 'If-None-Match': jsonCache.etag } : {},
    signal: AbortSignal.timeout(20_000)
  })
  if (response.status === 304 && jsonCache.body) return null
  if (!response.ok) throw new Error(`upstream returned HTTP ${response.status}`)
  const source = await response.json()
  const body = JSON.stringify(rewriteMagnets(source))
  jsonCache = { body, etag: response.headers.get('etag'), fetchedAt: Date.now() }
  return body
}

// ---------------------------------------------------------------------------
// HTTP app
// ---------------------------------------------------------------------------
const app = express()
app.set('trust proxy', 1)
app.disable('x-powered-by')

const httpLimiter = rateLimit({
  windowMs: 60_000,
  limit: CONFIG.RATE_LIMIT_PER_MIN,
  standardHeaders: 'draft-7',
  legacyHeaders: false,
  message: { error: 'Too many requests, slow down.' }
})
app.use((req, res, next) => {
  if (req.path.startsWith('/ws/')) return next()
  return httpLimiter(req, res, next)
})

app.get('/healthz', (_req, res) => {
  res.json({ ok: true, active: activeCount, torrents: torrents.size })
})

app.get('/', (req, res) => {
  if (req.query.magnet) return handleDownload(req, res)
  res.type('text/plain').send(
    'debdown — zero-retention magnet streamer\n\n' +
    'GET /:urlEncodedMagnet   (or /?magnet=<encoded>)\n' +
    'GET /rutrackerlinux-ws.json (also /json)\n' +
    '                           catalog with magnets using this server as web seed\n' +
    'GET /ws/<infohash>/<file>  BEP 19 web-seed endpoint (Range requests)\n' +
    'Optional: ?file=<index> to pick a file from a multi-file torrent\n\n' +
    'Example:\n' +
    '  /magnet%3A%3Fxt%3Durn%3Abtih%3A<40-or-64-hex-infohash>\n'
  )
})

async function handleDownload (req, res) {
  const raw = req.webSeedMagnet ?? req.params.magneturl ?? req.query.magnet
  const parsed = raw ? parseMagnet(raw) : null
  if (!parsed) {
    return res.status(400).json({ error: 'Invalid or missing magnet link (expected magnet:?xt=urn:btih:...)' })
  }

  const ip = req.ip || req.socket.remoteAddress || 'unknown'
  // Web-seed piece requests from Hydra are numerous and short-lived; never
  // rate-limit them, otherwise the torrent client sees 429s and falls back to
  // public peers instead of this server.
  if (!req.isWebSeed && (activeCount >= CONFIG.MAX_CONCURRENCY || (perIp.get(ip) || 0) >= CONFIG.PER_IP_LIMIT)) {
    res.set('Retry-After', '10')
    return res.status(429).json({ error: 'Server busy — too many concurrent downloads. Try again shortly.' })
  }

  activeCount++
  perIp.set(ip, (perIp.get(ip) || 0) + 1)

  const { infoHash, magnet } = parsed
  let entry = null
  let torrent = null
  let stream = null
  let released = false
  let stallTimer = null
  let durationTimer = null
  let onDownload = null
  let lastProgress = Date.now()
  const startedAt = Date.now()

  const release = () => {
    if (released) return
    released = true
    clearTimeout(stallTimer)
    clearTimeout(durationTimer)
    if (onDownload && torrent) torrent.off('download', onDownload)
    if (stream && typeof stream.destroy === 'function' && !stream.destroyed) stream.destroy()
    if (entry) {
      entry.refs--
      entry.lastUsed = Date.now()
      if (entry.refs <= 0) {
        // Keep the cache warm between libtorrent's many small piece requests;
        // destroy it after an idle period instead of after every Range.
        clearTimeout(entry.idleTimer)
        entry.idleTimer = setTimeout(() => {
          if (entry.refs > 0) return
          torrents.delete(infoHash)
          try { entry.torrent?.destroy() } catch { /* already gone */ }
          fs.rm(path.join(CONFIG.CACHE_ROOT, infoHash), { recursive: true, force: true }).catch(() => {})
        }, req.isWebSeed ? CONFIG.WEBSEED_IDLE_TTL_MS : 1000)
      }
    }
    activeCount--
    const next = (perIp.get(ip) || 1) - 1
    if (next <= 0) perIp.delete(ip)
    else perIp.set(ip, next)
  }

  try {
    const addOpts = {
      destroyStoreOnDestroy: true,
      strategy: 'sequential',
      maxWebConns: 8,
      uploads: 4
    }
    // Shared, refcounted torrent with an ephemeral local disk cache. Every
    // Range (including Hydra's web-seed piece requests) adds pieces to the
    // same cache, so later ranges are served locally at disk speed.
    addOpts.path = path.join(CONFIG.CACHE_ROOT, infoHash)
    entry = torrents.get(infoHash)
    if (entry) {
      clearTimeout(entry.idleTimer)
    } else {
      const fresh = client.add(withTrackers(magnet), addOpts)
      entry = { torrent: fresh, refs: 0, error: null, idleTimer: null, lastUsed: Date.now() }
      fresh.on('error', err => { entry.error = err })
      torrents.set(infoHash, entry)
      evictIdleTorrents()
    }
    entry.refs++
    entry.lastUsed = Date.now()
    torrent = entry.torrent

    await waitForMetadata(torrent, entry, CONFIG.METADATA_TIMEOUT_MS)
    if (entry.error) throw entry.error
    if (released || res.destroyed || res.writableEnded) return

    // Web seeds only fetch the pieces inside the requested Range, so total
    // torrent size is irrelevant there; only direct full streams are capped.
    if (!req.isWebSeed && torrent.length > CONFIG.MAX_SIZE_BYTES) {
      const err = new Error('Torrent exceeds the configured size limit')
      err.status = 413
      throw err
    }

    const file = chooseFile(torrent, req.query.file, req.webSeedFileName)
    if (!file) {
      const err = new Error('Torrent contains no downloadable files')
      err.status = 400
      throw err
    }

    const range = parseRange(req.headers.range, file.length)
    if (range.invalid) {
      res.set('Content-Range', `bytes */${file.length}`)
      release()
      return res.status(range.unsatisfiable ? 416 : 400).end()
    }

    // Prioritize a window of pieces ahead of a web-seed Range so the next
    // sequential request from libtorrent is already cached locally.
    if (req.isWebSeed && torrent.pieceLength && torrent.pieces?.length) {
      try {
        const startPiece = Math.floor((range.start + file.offset) / torrent.pieceLength)
        const endPiece = Math.min(
          torrent.pieces.length - 1,
          Math.floor((range.end + file.offset) / torrent.pieceLength) + CONFIG.PREFETCH_PIECES
        )
        if (endPiece >= startPiece) torrent.critical(startPiece, endPiece)
      } catch { /* best effort */ }
    }

    const contentLength = range.end - range.start + 1
    res.status(range.start === 0 && range.end === file.length - 1 ? 200 : 206)
    res.set({
      'Content-Type': file.type || 'application/octet-stream',
      'Content-Length': String(contentLength),
      'Accept-Ranges': 'bytes',
      'Content-Disposition': `inline; filename*=UTF-8''${encodeURIComponent(safeFilename(file.name))}`,
      'Cache-Control': 'no-store',
      'X-Content-Type-Options': 'nosniff'
    })
    if (res.statusCode === 206) {
      res.set('Content-Range', `bytes ${range.start}-${range.end}/${file.length}`)
    }

    stream = file.createReadStream({ start: range.start, end: range.end })

    const armTimers = () => {
      clearTimeout(stallTimer)
      stallTimer = setTimeout(() => {
        if (res.destroyed || res.writableEnded) return release()
        const err = new Error('Download stalled (no peer progress)')
        err.status = 504
        if (!res.headersSent) {
          release()
          res.status(504).json({ error: err.message })
        } else {
          res.destroy(err)
        }
      }, CONFIG.STALL_TIMEOUT_MS)
    }

    onDownload = () => {
      lastProgress = Date.now()
      armTimers()
    }
    torrent.on('download', onDownload)
    armTimers()

    durationTimer = setTimeout(() => {
      const err = new Error('Download exceeded maximum duration')
      err.status = 504
      if (res.headersSent) res.destroy(err)
      else { release(); res.status(504).json({ error: err.message }) }
    }, CONFIG.MAX_DURATION_MS)

    res.once('close', () => {
      const seconds = Math.max((Date.now() - startedAt) / 1000, 0.001)
      const mbps = (contentLength * 8) / seconds / 1_000_000
      console.log(`[done] ${infoHash.slice(0, 12)} bytes=${contentLength} seconds=${seconds.toFixed(2)} mbps=${mbps.toFixed(2)} webseed=${!!req.isWebSeed}`)
      stream?.destroy()
      release()
    })

    stream.on('error', err => {
      console.error(`[stream] ${infoHash.slice(0, 12)}:`, err?.message || err)
      if (res.headersSent) res.destroy(err)
      else { release(); res.status(502).json({ error: 'Stream failed: ' + (err?.message || err) }) }
    })

    stream.pipe(res)
    console.log(`[start] ${infoHash.slice(0, 12)} ${safeFilename(file.name)} bytes=${contentLength} ip=${ip} lastProgress=${lastProgress}`)
  } catch (err) {
    if (!res.headersSent) {
      release()
      res.status(err.status || 500).json({ error: err?.message || 'Download failed' })
    } else {
      res.destroy(err)
    }
  }
}

// BEP 19 web seed for Hydra's libtorrent client. libtorrent requests
// <ws-base>/<torrent filename> with Range headers; the filename is only used
// to pick the right file in multi-file torrents.
app.get('/ws/:infohash/*rest', (req, res) => {
  const infoHash = String(req.params.infohash || '').toLowerCase()
  if (!/^[a-f0-9]{40}$|^[a-f0-9]{64}$/.test(infoHash)) {
    return res.status(400).json({ error: 'Invalid infohash in web seed URL' })
  }
  const rest = req.params.rest
  const tail = Array.isArray(rest) ? rest.join('/') : String(rest || '')
  let fileName = ''
  try { fileName = decodeURIComponent(tail.split('/').filter(Boolean).pop() || '') } catch { /* ignore */ }
  req.webSeedFileName = fileName
  req.webSeedMagnet = magnetByHash.get(infoHash) || `magnet:?xt=urn:btih:${infoHash}`
  req.isWebSeed = true
  return handleDownload(req, res)
})

// Hydra's source importer expects a direct .json URL, so expose the same
// catalog under several conventional file-style paths as well as /json.
app.get(['/json', '/json.json', '/rutrackerlinux.json', '/source.json', '/rutrackerlinux-ws.json'], async (_req, res) => {
  const fresh = Date.now() - jsonCache.fetchedAt < CONFIG.JSON_CACHE_TTL_MS && jsonCache.body
  if (!fresh) {
    try {
      await fetchJsonSource()
    } catch (err) {
      if (!jsonCache.body) {
        return res.status(502).json({ error: `Could not fetch source JSON: ${err?.message || err}` })
      }
      // Upstream is down but we have a cached copy — serve it as stale.
      return res.set('X-Cache', 'STALE')
        .type('application/json; charset=utf-8')
        .send(jsonCache.body)
    }
  }
  res.set({
    'Content-Type': 'application/json; charset=utf-8',
    'Access-Control-Allow-Origin': '*',
    'Cache-Control': 'public, max-age=60',
    'X-Cache': fresh ? 'HIT' : 'MISS'
  })
  res.send(jsonCache.body)
})

app.get('/:magneturl', handleDownload)

app.use((err, _req, res, _next) => {
  console.error('[http]', err)
  if (!res.headersSent) res.status(500).json({ error: 'Internal server error' })
})

const server = app.listen(CONFIG.PORT, '0.0.0.0', () => {
  console.log(`debdown listening on 0.0.0.0:${CONFIG.PORT} (pid ${process.pid})`)
})

function shutdown () {
  server.close(() => {
    client.destroy(() => process.exit(0))
    setTimeout(() => process.exit(0), 3000).unref()
  })
}
process.on('SIGTERM', shutdown)
process.on('SIGINT', shutdown)

// Avoid unhandled rejections taking down the whole process.
process.on('unhandledRejection', reason => {
  // WebTorrent can call a late ut_metadata callback after a client is torn
  // down; those are harmless and otherwise flood the log during web seeding.
  if (String(reason?.message || reason).includes("_debugId")) return
  console.error('[unhandledRejection]', reason)
})
