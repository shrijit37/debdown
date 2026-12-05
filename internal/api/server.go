package api

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/shrijit37/debdown/internal/engine"
	"github.com/shrijit37/debdown/internal/tracker"
)

// Config is everything the service needs, filled from the environment.
type Config struct {
	Port            int
	CacheRoot       string
	MaxCacheBytes   int64
	PrefetchPieces  int
	ImmediatePieces int
	MaxConns        int
	MaxWebseedConns int
	WebseedPerIP    int
	EvictKeepBehind int
	ProxyURL        string
	TorrentPort     int
	MetadataTimeout time.Duration
	PieceTimeout    time.Duration
	MaxConcurrency  int
	PerIPLimit      int
	RateLimitPerMin int
	MaxSizeBytes    int64
	WebseedIdleTTL  time.Duration
	SourceJSONURL   string
	JSONBaseURL     string
	WSBaseURL       string
	Trackers        []string
	RotateInterval  time.Duration
}

// ErrBusy is returned when a different torrent is requested while the active
// one still has readers. The service is single-client, so switching then would
// abort a live download.
var ErrBusy = errors.New("another download is active")

// Server wires the HTTP API, the catalog cache and the torrent manager.
type Server struct {
	cfg           Config
	mgr           *Manager
	limiter       *ipLimiter
	active        atomic.Int64
	webseedActive atomic.Int64
	perIPMu       sync.Mutex
	perIP         map[string]int
	wsIPMu        sync.Mutex
	wsIP          map[string]int
	magnets       map[string]string
	magMu         sync.RWMutex
	catalog       []byte
	catalogT      time.Time
	catMu         sync.Mutex
	catETag       string
	client        *http.Client
}

// New builds a Server and starts the janitor that evicts the RAM cache.
func New(cfg Config) *Server {
	s := &Server{
		cfg:     cfg,
		perIP:   make(map[string]int),
		wsIP:    make(map[string]int),
		magnets: make(map[string]string),
		client:  &http.Client{Timeout: 25 * time.Second},
	}
	s.limiter = &ipLimiter{limit: cfg.RateLimitPerMin, m: make(map[string]*ipWindow)}
	s.mgr = newManager(cfg)
	_ = os.MkdirAll(cfg.CacheRoot, 0o755)
	s.loadMagnets()
	go s.mgr.janitor(context.Background())
	return s
}

// Handler returns the HTTP router.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /debug", s.handleDebug)
	mux.HandleFunc("GET /", s.handleRoot)
	for _, p := range []string{"/json", "/json.json", "/rutrackerlinux.json", "/source.json", "/rutrackerlinux-ws.json"} {
		mux.HandleFunc("GET "+p, s.handleCatalog)
	}
	mux.HandleFunc("GET /ws/{infohash}/{rest...}", s.handleWebSeed)
	mux.HandleFunc("GET /{magnet}", s.handleDirect)
	return mux
}

// ---------------------------------------------------------------------------
// Torrent manager: exactly one active torrent, RAM-backed and rotation-based.
// ---------------------------------------------------------------------------

type Manager struct {
	ensureMu       sync.Mutex
	peerMu         sync.Mutex
	mu             sync.Mutex
	peerCancel     context.CancelFunc
	peerID         [20]byte
	cfg            Config
	sess           *engine.Session
	hash           string
	magnet         string
	dir            string
	readers        int
	lastPiece      int
	evictedThrough int
	lastUsed       time.Time
	winMu          sync.Mutex
	windows        map[int64]readerWindow
	winSeq         atomic.Int64
}

// readerWindow is one live HTTP range reader's current piece window.
type readerWindow struct {
	start, end int
	at         time.Time
}

func newManager(cfg Config) *Manager {
	return &Manager{cfg: cfg, lastUsed: time.Now(), peerID: tracker.NewPeerID()}
}

// Ensure makes hash the active torrent. Metadata resolution can take tens of
// seconds, so it never holds m.mu; health checks and readers keep moving.
func (m *Manager) Ensure(hash, magnet string) (*engine.Session, error) {
	m.ensureMu.Lock()
	defer m.ensureMu.Unlock()

	m.mu.Lock()
	if m.sess != nil && m.hash == hash {
		m.readers++
		m.lastUsed = time.Now()
		es := m.sess
		m.mu.Unlock()
		return es, nil
	}
	if m.sess != nil && m.readers > 0 {
		m.mu.Unlock()
		return nil, ErrBusy
	}
	m.dropLocked()
	m.mu.Unlock()

	dir := filepath.Join(m.cfg.CacheRoot, hash)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create cache dir: %w", err)
	}

	host, port := proxyHostPort(m.cfg.ProxyURL)
	es, err := engine.New(engine.Options{
		SavePath:      dir,
		ListenPort:    m.cfg.TorrentPort,
		ConnLimit:     m.cfg.MaxConns,
		ProxyHost:     host,
		ProxyPort:     port,
		ProxyTrackers: host != "",
		ProxyPeers:    host != "",
	})
	if err != nil {
		os.RemoveAll(dir)
		return nil, err
	}
	full := withTrackers(magnet, m.cfg.Trackers)
	if err := es.Add(full, hash); err != nil {
		es.Close()
		os.RemoveAll(dir)
		return nil, err
	}

	// libtorrent's own tracker path can sit on stale peers for a minute or
	// more, and until we have metadata there is nothing to stream. Scrape and
	// dial peers immediately instead of waiting for the metadata loop.
	m.startPeerBootstrap(es, hash, full)

	deadline := time.Now().Add(m.cfg.MetadataTimeout)
	for {
		st := es.Status()
		if st.HasMetadata && st.PieceLength > 0 {
			break
		}
		if time.Now().After(deadline) {
			es.Close()
			os.RemoveAll(dir)
			if st.Error != "" {
				return nil, fmt.Errorf("metadata timeout: %s", st.Error)
			}
			return nil, errors.New("metadata timeout")
		}
		time.Sleep(100 * time.Millisecond)
	}

	m.mu.Lock()
	m.sess = es
	m.hash = hash
	m.magnet = magnet
	m.dir = dir
	m.lastPiece = 0
	m.evictedThrough = 0
	m.readers = 1
	m.lastUsed = time.Now()
	m.mu.Unlock()

	return es, nil
}

// startPeerBootstrap scrapes every tracker in the magnet and dials the peers.
func (m *Manager) startPeerBootstrap(es *engine.Session, hash, magnet string) {
	trackers := trackersFromMagnet(magnet)
	if len(trackers) == 0 || len(hash) != 40 {
		return
	}
	raw, err := hex.DecodeString(hash)
	if err != nil || len(raw) != 20 {
		return
	}
	var ih [20]byte
	copy(ih[:], raw)
	left := es.Status().TotalSize
	if left <= 0 {
		// Before metadata we have no size; 0 would announce us as a seed.
		left = 1
	}

	m.peerMu.Lock()
	if m.peerCancel != nil {
		m.peerCancel()
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.peerCancel = cancel
	m.peerMu.Unlock()

	go func() {
		for attempt := 0; attempt < 10; attempt++ {
			if ctx.Err() != nil {
				return
			}
			peers := tracker.Fetch(ctx, trackers, tracker.Announce{
				InfoHash: ih,
				PeerID:   m.peerID,
				Port:     m.cfg.TorrentPort,
				Left:     left,
			})
			if len(peers) > 0 {
				n := es.ConnectPeers(peers)
				fmt.Printf("[peers] %s scraped=%d dialed=%d\n", hash[:12], len(peers), n)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(30 * time.Second):
			}
		}
	}()
}

func (m *Manager) stopPeerBootstrap() {
	m.peerMu.Lock()
	if m.peerCancel != nil {
		m.peerCancel()
		m.peerCancel = nil
	}
	m.peerMu.Unlock()
}

// Status returns the active torrent status, or a zero value when idle.
func (m *Manager) Status() engine.Status {
	m.mu.Lock()
	es := m.sess
	m.mu.Unlock()
	if es == nil {
		return engine.Status{}
	}
	return es.Status()
}

// Files returns the active torrent's file list.
func (m *Manager) Files() []engine.File {
	m.mu.Lock()
	es := m.sess
	m.mu.Unlock()
	if es == nil {
		return nil
	}
	return es.Files()
}

func (m *Manager) EndRead() {
	m.mu.Lock()
	if m.readers > 0 {
		m.readers--
	}
	m.lastUsed = time.Now()
	m.mu.Unlock()
}

func (m *Manager) Touch() {
	m.mu.Lock()
	m.lastUsed = time.Now()
	m.mu.Unlock()
}

func (m *Manager) SetLastPiece(p int) {
	m.mu.Lock()
	m.lastPiece = p
	m.mu.Unlock()
}

// EvictedThrough is the first piece still resident in the cache file.
func (m *Manager) EvictedThrough() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.evictedThrough
}

func (m *Manager) SetEvictedThrough(p int) {
	m.mu.Lock()
	if p > m.evictedThrough {
		m.evictedThrough = p
	}
	m.mu.Unlock()
}

// ResetEvictedThrough moves the watermark backwards after a recheck so a
// backward seek can re-download from the requested piece.
func (m *Manager) ResetEvictedThrough(p int) {
	m.mu.Lock()
	m.evictedThrough = p
	m.mu.Unlock()
}

// NewReaderWindow registers a range reader and returns its id.
func (m *Manager) NewReaderWindow() int64 { return m.winSeq.Add(1) }

// SetReaderWindow updates one reader's window and applies the union of every
// live reader's window. Hydra opens several concurrent ranges (one per file
// chunk); a single shared window made them cancel each other's requests.
func (m *Manager) SetReaderWindow(id int64, sess *engine.Session, start, end, immediate int) {
	m.winMu.Lock()
	defer m.winMu.Unlock()
	if m.windows == nil {
		m.windows = make(map[int64]readerWindow)
	}
	now := time.Now()
	for k, w := range m.windows {
		// Longer than PieceTimeout so an active reader is never pruned mid-wait.
		if now.Sub(w.at) > 10*time.Minute {
			delete(m.windows, k)
		}
	}
	m.windows[id] = readerWindow{start: start, end: end, at: now}
	for len(m.windows) > 16 {
		var oldest int64
		var oldestAt time.Time
		first := true
		for k, w := range m.windows {
			if first || w.at.Before(oldestAt) {
				oldest, oldestAt, first = k, w.at, false
			}
		}
		delete(m.windows, oldest)
	}
	starts := make([]int, 0, len(m.windows))
	ends := make([]int, 0, len(m.windows))
	for _, w := range m.windows {
		starts = append(starts, w.start)
		ends = append(ends, w.end)
	}
	sess.SetWindows(starts, ends, immediate)
}

// ClearReaderWindow removes a finished reader and re-applies the union.
func (m *Manager) ClearReaderWindow(id int64, sess *engine.Session, immediate int) {
	m.winMu.Lock()
	defer m.winMu.Unlock()
	delete(m.windows, id)
	starts := make([]int, 0, len(m.windows))
	ends := make([]int, 0, len(m.windows))
	for _, w := range m.windows {
		starts = append(starts, w.start)
		ends = append(ends, w.end)
	}
	if sess != nil {
		sess.SetWindows(starts, ends, immediate)
	}
}

// WindowCount reports how many reader windows are live.
func (m *Manager) WindowCount() int {
	m.winMu.Lock()
	defer m.winMu.Unlock()
	return len(m.windows)
}

func (m *Manager) Snapshot() (hash string, readers int, lastPiece int, lastUsed time.Time, installed bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hash, m.readers, m.lastPiece, m.lastUsed, m.sess != nil
}

func (m *Manager) janitor(ctx context.Context) {
	t := time.NewTicker(m.cfg.RotateInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			m.collect()
		}
	}
}

func (m *Manager) collect() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sess == nil || m.readers > 0 {
		return
	}
	downloaded := m.sess.Downloaded()
	idle := time.Since(m.lastUsed)
	overBudget := downloaded > m.cfg.MaxCacheBytes
	idleOut := idle > m.cfg.WebseedIdleTTL
	if !overBudget && !idleOut {
		return
	}
	reason := "cache budget"
	if idleOut && !overBudget {
		reason = "idle"
	}
	short := m.hash
	if len(short) > 12 {
		short = short[:12]
	}
	fmt.Printf("[reset] %s reason=%s downloaded=%d idle=%s\n", short, reason, downloaded, idle.Round(time.Second))
	m.dropLocked()
}

func (m *Manager) dropLocked() {
	m.stopPeerBootstrap()
	m.winMu.Lock()
	m.windows = nil
	m.winMu.Unlock()
	if m.sess != nil {
		m.sess.Close()
		m.sess = nil
	}
	if m.dir != "" {
		os.RemoveAll(m.dir)
	}
	m.hash = ""
	m.magnet = ""
	m.dir = ""
	m.lastPiece = 0
	m.evictedThrough = 0
}

// ---------------------------------------------------------------------------
// Catalog: upstream JSON with magnet links rewritten to use our web seed.
// ---------------------------------------------------------------------------

func (s *Server) loadMagnets() {
	b, err := os.ReadFile(filepath.Join(s.cfg.CacheRoot, "magnets.json"))
	if err != nil {
		return
	}
	var m map[string]string
	if json.Unmarshal(b, &m) == nil {
		s.magMu.Lock()
		s.magnets = m
		s.magMu.Unlock()
	}
}

func (s *Server) saveMagnets() {
	s.magMu.RLock()
	b, err := json.Marshal(s.magnets)
	s.magMu.RUnlock()
	if err != nil {
		return
	}
	_ = os.WriteFile(filepath.Join(s.cfg.CacheRoot, "magnets.json"), b, 0o644)
}

func (s *Server) lookupMagnet(hash string) string {
	s.magMu.RLock()
	m := s.magnets[hash]
	s.magMu.RUnlock()
	if m != "" {
		return m
	}
	return "magnet:?xt=urn:btih:" + hash
}

func (s *Server) webSeedMagnet(magnet string) string {
	hash, ok := parseInfoHash(magnet)
	if !ok {
		return magnet
	}
	s.magMu.Lock()
	s.magnets[hash] = magnet
	s.magMu.Unlock()

	seed := s.cfg.WSBaseURL + "/ws/" + hash + "/"
	sep := "&"
	if !strings.Contains(magnet, "?") {
		sep = "?"
	}
	return magnet + sep + "ws=" + url.QueryEscape(seed)
}

func rewriteMagnets(v interface{}, fn func(string) string, forwardBase string) interface{} {
	switch t := v.(type) {
	case []interface{}:
		for i := range t {
			t[i] = rewriteMagnets(t[i], fn, forwardBase)
		}
		return t
	case map[string]interface{}:
		for k := range t {
			t[k] = rewriteMagnets(t[k], fn, forwardBase)
		}
		uris, ok := t["uris"].([]interface{})
		if !ok {
			return t
		}
		var magnets []string
		for _, u := range uris {
			if str, ok := u.(string); ok && strings.HasPrefix(str, "magnet:?") {
				magnets = append(magnets, str)
			}
		}
		if len(magnets) == 0 {
			return t
		}
		for i, u := range uris {
			if str, ok := u.(string); ok && strings.HasPrefix(str, "magnet:?") {
				uris[i] = fn(str)
			}
		}
		fw := make([]interface{}, len(magnets))
		for i, m := range magnets {
			fw[i] = forwardBase + "/" + url.PathEscape(m)
		}
		t["forwarderUris"] = fw
		return t
	default:
		return v
	}
}

func (s *Server) getCatalog(ctx context.Context, force bool) ([]byte, error) {
	s.catMu.Lock()
	defer s.catMu.Unlock()

	if !force && s.catalog != nil && time.Since(s.catalogT) < 5*time.Minute {
		return s.catalog, nil
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.cfg.SourceJSONURL, nil)
	if err != nil {
		return nil, err
	}
	if s.catETag != "" {
		req.Header.Set("If-None-Match", s.catETag)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		if s.catalog != nil {
			return s.catalog, nil
		}
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotModified && s.catalog != nil {
		s.catalogT = time.Now()
		return s.catalog, nil
	}
	if resp.StatusCode != http.StatusOK {
		if s.catalog != nil {
			return s.catalog, nil
		}
		return nil, fmt.Errorf("upstream returned HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return nil, err
	}

	var root interface{}
	if err := json.Unmarshal(body, &root); err != nil {
		return nil, fmt.Errorf("decode upstream: %w", err)
	}

	s.magMu.Lock()
	s.magnets = make(map[string]string)
	s.magMu.Unlock()

	rewritten := rewriteMagnets(root, s.webSeedMagnet, s.cfg.JSONBaseURL)
	out, err := json.Marshal(rewritten)
	if err != nil {
		return nil, err
	}
	s.catalog = out
	s.catalogT = time.Now()
	s.catETag = resp.Header.Get("ETag")
	s.saveMagnets()
	return out, nil
}

// ---------------------------------------------------------------------------
// HTTP handlers
// ---------------------------------------------------------------------------

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	hash, readers, lastPiece, lastUsed, installed := s.mgr.Snapshot()
	st := s.mgr.Status()
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"ok":            true,
		"active":        s.active.Load(),
		"readers":       readers,
		"torrent":       hash,
		"installed":     installed,
		"peers":         st.NumPeers,
		"seeds":         st.NumSeeds,
		"download_mbps": float64(st.DownloadRate) * 8 / 1e6,
		"downloaded":    st.Downloaded,
		"last_piece":    lastPiece,
		"idle_s":        time.Since(lastUsed).Seconds(),
	})
}

func (s *Server) handleDebug(w http.ResponseWriter, _ *http.Request) {
	hash, readers, lastPiece, lastUsed, installed := s.mgr.Snapshot()
	out := map[string]interface{}{
		"torrent":         hash,
		"installed":       installed,
		"readers":         readers,
		"last_piece":      lastPiece,
		"idle_s":          time.Since(lastUsed).Seconds(),
		"cache_root":      s.cfg.CacheRoot,
		"webseed_active":  s.webseedActive.Load(),
		"evicted_through": s.mgr.EvictedThrough(),
		"reader_windows":  s.mgr.WindowCount(),
	}
	if installed {
		out["status"] = s.mgr.Status()
		out["files"] = s.mgr.Files()
		out["downloaded"] = s.mgr.Status().Downloaded
	}
	if fi, err := os.Stat(s.cfg.CacheRoot); err == nil {
		out["cache_dir"] = fi
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleRoot(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/" && r.URL.Query().Get("magnet") != "" {
		s.handleDirect(w, r)
		return
	}
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	fmt.Fprint(w, "debdown — RAM-first magnet streamer (libtorrent + Go)\n\n"+
		"GET /rutrackerlinux-ws.json   catalog with magnets using this server as web seed\n"+
		"GET /ws/<infohash>/<file>     BEP 19 web-seed endpoint (Range requests)\n"+
		"GET /<urlEncodedMagnet>       stream the largest file of a magnet\n"+
		"GET /healthz | /debug\n")
}

func (s *Server) handleCatalog(w http.ResponseWriter, r *http.Request) {
	body, err := s.getCatalog(r.Context(), false)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "catalog fetch failed: " + err.Error()})
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Cache-Control", "public, max-age=60")
	w.Header().Set("X-Cache", "HIT")
	_, _ = w.Write(body)
}

func (s *Server) handleWebSeed(w http.ResponseWriter, r *http.Request) {
	hash := strings.ToLower(r.PathValue("infohash"))
	if !validHash(hash) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid infohash"})
		return
	}
	rest := r.PathValue("rest")
	hint := path.Base(rest)
	s.serveFile(w, r, hash, hint, true)
}

func (s *Server) handleDirect(w http.ResponseWriter, r *http.Request) {
	raw := r.URL.Query().Get("magnet")
	if raw == "" {
		raw = strings.TrimPrefix(r.URL.Path, "/")
		if decoded, err := url.PathUnescape(raw); err == nil {
			raw = decoded
		}
	}
	hash, ok := parseInfoHash(raw)
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid or missing magnet link"})
		return
	}
	s.serveFile(w, r, hash, "", false)
}

func (s *Server) serveFile(w http.ResponseWriter, r *http.Request, hash, fileHint string, webseed bool) {
	ip := clientIP(r)
	if webseed {
		// A web seed is fetched as many parallel ranges, so it cannot use the
		// one-request gate. Cap it per client and globally instead.
		if !s.wsAcquire(ip) {
			w.Header().Set("Retry-After", "5")
			writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "too many web-seed connections"})
			return
		}
		defer s.wsRelease(ip)
	} else {
		if !s.limiter.allow(ip, time.Now().Unix()) {
			w.Header().Set("Retry-After", "10")
			writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "too many requests, slow down"})
			return
		}
		if s.active.Load() >= int64(s.cfg.MaxConcurrency) || s.perIPCount(ip) >= s.cfg.PerIPLimit {
			w.Header().Set("Retry-After", "10")
			writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "server busy — too many concurrent downloads"})
			return
		}
		s.active.Add(1)
		defer s.active.Add(-1)
		s.perIPAdd(ip, 1)
		defer s.perIPAdd(ip, -1)
	}

	magnet := s.lookupMagnet(hash)
	sess, err := s.mgr.Ensure(hash, magnet)
	if err != nil {
		if errors.Is(err, ErrBusy) {
			w.Header().Set("Retry-After", "5")
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	// Ensure registers this reader; EndRead must always run.
	defer s.mgr.EndRead()
	winID := s.mgr.NewReaderWindow()
	defer s.mgr.ClearReaderWindow(winID, sess, s.cfg.ImmediatePieces)

	files := sess.Files()
	file, ok := pickFile(files, r.URL.Query().Get("file"), fileHint)
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "torrent contains no downloadable files"})
		return
	}

	st := sess.Status()
	if st.PieceLength <= 0 {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "torrent has no piece length"})
		return
	}
	if !webseed && s.cfg.MaxSizeBytes > 0 && st.TotalSize > s.cfg.MaxSizeBytes {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "torrent exceeds the configured size limit"})
		return
	}

	rng, err := parseRange(r.Header.Get("Range"), file.Length)
	if err != nil {
		if errors.Is(err, errUnsatisfiable) {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", file.Length))
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	pl := int64(st.PieceLength)
	absStart := file.Offset + rng.Start
	absEnd := file.Offset + rng.End // inclusive
	firstPiece := int(absStart / pl)
	lastPiece := int(absEnd / pl)
	if firstPiece < 0 {
		firstPiece = 0
	}
	if lastPiece >= st.NumPieces {
		lastPiece = st.NumPieces - 1
	}

	// A backward seek into an evicted region must make libtorrent forget those
	// pieces before we can download them again.
	if firstPiece < s.mgr.EvictedThrough() {
		sess.ForceRecheck()
		s.mgr.ResetEvictedThrough(firstPiece)
		time.Sleep(200 * time.Millisecond)
		deadline := time.Now().Add(45 * time.Second)
		for sess.Checking() && time.Now().Before(deadline) {
			time.Sleep(100 * time.Millisecond)
		}
	}

	s.mgr.SetReaderWindow(winID, sess, firstPiece, s.prefetchEnd(firstPiece, lastPiece, pl), s.cfg.ImmediatePieces)
	s.mgr.SetLastPiece(firstPiece)

	// Wait for the first piece before committing headers, so a cold torrent can
	// still answer 504 instead of a truncated 200.
	if !s.waitPiece(sess, firstPiece) {
		writeJSON(w, http.StatusGatewayTimeout, map[string]string{"error": "first piece did not arrive in time"})
		return
	}

	absPath := filepath.Join(sess.SavePath(), filepath.FromSlash(file.Path))
	f, err := os.OpenFile(absPath, os.O_RDWR, 0)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "open piece file: " + err.Error()})
		return
	}
	defer f.Close()

	length := rng.End - rng.Start + 1
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
	w.Header().Set("Content-Disposition", "inline; filename*=UTF-8''"+url.PathEscape(file.Name))
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if rng.Start == 0 && rng.End == file.Length-1 {
		w.WriteHeader(http.StatusOK)
	} else {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", rng.Start, rng.End, file.Length))
		w.WriteHeader(http.StatusPartialContent)
	}
	if r.Method == http.MethodHead {
		return
	}

	started := time.Now()
	short := hash
	if len(short) > 12 {
		short = short[:12]
	}
	fmt.Printf("[start] %s file=%q bytes=%d webseed=%v ip=%s\n", short, file.Name, length, webseed, ip)

	flusher, _ := w.(http.Flusher)
	buf := make([]byte, 1<<20)

	for p := firstPiece; p <= lastPiece; p++ {
		if p != firstPiece && !s.waitPiece(sess, p) {
			fmt.Printf("[stall] %s piece=%d waited>%s\n", short, p, s.cfg.PieceTimeout)
			return
		}
		if (p-firstPiece)%8 == 0 {
			s.mgr.SetReaderWindow(winID, sess, p, s.prefetchEnd(p, lastPiece, pl), s.cfg.ImmediatePieces)
			s.mgr.SetLastPiece(p)
		}

		lo := int64(p) * pl
		if lo < absStart {
			lo = absStart
		}
		hi := (int64(p)+1)*pl - 1
		if hi > absEnd {
			hi = absEnd
		}
		if hi < lo {
			continue
		}
		off := lo - file.Offset
		rem := hi - lo + 1
		for rem > 0 {
			n := int64(len(buf))
			if n > rem {
				n = rem
			}
			if _, err := f.ReadAt(buf[:n], off); err != nil {
				fmt.Printf("[read] %s offset=%d: %v\n", short, off, err)
				return
			}
			if _, err := w.Write(buf[:n]); err != nil {
				return
			}
			off += n
			rem -= n
		}
		s.maybeEvict(sess, f, p, file, pl)
		if flusher != nil {
			flusher.Flush()
		}
	}

	seconds := time.Since(started).Seconds()
	if seconds < 0.001 {
		seconds = 0.001
	}
	mbps := float64(length) * 8 / seconds / 1e6
	fmt.Printf("[done] %s file=%q bytes=%d seconds=%.2f mbps=%.2f webseed=%v\n", short, file.Name, length, seconds, mbps, webseed)
}

const (
	fallocKeepSize  = 0x01
	fallocPunchHole = 0x02
)

// maybeEvict punches already-served pieces out of the RAM cache once the
// verified download exceeds the cache budget. Keeping a few dozen pieces behind
// the read head gives the disk thread time to flush them first.
func (s *Server) maybeEvict(sess *engine.Session, f *os.File, p int, file engine.File, pl int64) {
	if s.cfg.MaxCacheBytes <= 0 || pl <= 0 || file.Length <= 0 {
		return
	}
	if sess.Downloaded() <= s.cfg.MaxCacheBytes {
		return
	}
	keep := s.cfg.EvictKeepBehind
	if keep < 2 {
		keep = 2
	}
	through := p - keep
	prev := s.mgr.EvictedThrough()
	if through <= prev {
		return
	}
	sess.FlushCache()
	for q := prev; q < through; q++ {
		lo := int64(q) * pl
		hi := lo + pl
		if hi <= file.Offset || lo >= file.Offset+file.Length {
			continue
		}
		if lo < file.Offset {
			lo = file.Offset
		}
		if hi > file.Offset+file.Length {
			hi = file.Offset + file.Length
		}
		alo := lo - file.Offset
		ahi := hi - file.Offset
		// tmpfs rejects unaligned hole punches.
		if rem := alo % 4096; rem != 0 {
			alo += 4096 - rem
		}
		if rem := ahi % 4096; rem != 0 {
			ahi -= rem
		}
		if ahi > alo {
			_ = syscall.Fallocate(int(f.Fd()),
				fallocKeepSize|fallocPunchHole, alo, ahi-alo)
		}
	}
	s.mgr.SetEvictedThrough(through)
}

// prefetchEnd bounds the download-ahead window to the requested range plus one
// spare piece, and never more than PrefetchPieces beyond the read head. A small
// Range request must not pull gigabytes of pieces into the RAM cache.
func (s *Server) prefetchEnd(firstPiece, lastPiece int, pieceLen int64) int {
	if firstPiece < 0 {
		firstPiece = 0
	}
	win := s.cfg.PrefetchPieces
	if win < 2 {
		win = 2
	}
	end := lastPiece + 1
	if end > firstPiece+win {
		end = firstPiece + win
	}
	if end < firstPiece {
		end = firstPiece
	}
	if pieceLen > 0 && s.cfg.MaxCacheBytes > 0 {
		if maxWin := int(s.cfg.MaxCacheBytes / pieceLen); maxWin >= 1 && end-firstPiece > maxWin {
			end = firstPiece + maxWin
		}
	}
	return end
}

func trackersFromMagnet(magnet string) []string {
	u, err := url.Parse(magnet)
	if err != nil {
		return nil
	}
	seen := make(map[string]struct{})
	out := make([]string, 0, 8)
	for _, tr := range u.Query()["tr"] {
		tr = strings.TrimSpace(tr)
		if tr == "" {
			continue
		}
		if _, ok := seen[tr]; ok {
			continue
		}
		seen[tr] = struct{}{}
		out = append(out, tr)
	}
	return out
}

func (s *Server) waitPiece(sess *engine.Session, piece int) bool {
	deadline := time.Now().Add(s.cfg.PieceTimeout)
	for {
		if sess.HavePiece(piece) {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// wsAcquire admits a web-seed range request within per-client and global caps.
func (s *Server) wsAcquire(ip string) bool {
	if s.cfg.MaxWebseedConns > 0 && s.webseedActive.Load() >= int64(s.cfg.MaxWebseedConns) {
		return false
	}
	s.wsIPMu.Lock()
	defer s.wsIPMu.Unlock()
	if s.cfg.WebseedPerIP > 0 && s.wsIP[ip] >= s.cfg.WebseedPerIP {
		return false
	}
	s.wsIP[ip]++
	s.webseedActive.Add(1)
	return true
}

func (s *Server) wsRelease(ip string) {
	s.wsIPMu.Lock()
	if s.wsIP[ip] <= 1 {
		delete(s.wsIP, ip)
	} else {
		s.wsIP[ip]--
	}
	s.wsIPMu.Unlock()
	s.webseedActive.Add(-1)
}

func (s *Server) perIPCount(ip string) int {
	s.perIPMu.Lock()
	defer s.perIPMu.Unlock()
	return s.perIP[ip]
}

func (s *Server) perIPAdd(ip string, delta int) {
	s.perIPMu.Lock()
	defer s.perIPMu.Unlock()
	n := s.perIP[ip] + delta
	if n <= 0 {
		delete(s.perIP, ip)
	} else {
		s.perIP[ip] = n
	}
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

var (
	errUnsatisfiable = errors.New("range not satisfiable")
	errBadRange      = errors.New("invalid range")
)

type byteRange struct{ Start, End int64 }

func parseRange(header string, size int64) (byteRange, error) {
	if size <= 0 {
		return byteRange{}, errBadRange
	}
	if strings.TrimSpace(header) == "" {
		return byteRange{0, size - 1}, nil
	}
	h := strings.TrimSpace(header)
	if !strings.HasPrefix(h, "bytes=") {
		return byteRange{}, errBadRange
	}
	spec := strings.TrimSpace(strings.TrimPrefix(h, "bytes="))
	if comma := strings.IndexByte(spec, ','); comma >= 0 {
		spec = spec[:comma]
	}
	parts := strings.SplitN(spec, "-", 2)
	if len(parts) != 2 {
		return byteRange{}, errBadRange
	}
	startStr, endStr := strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1])

	if startStr == "" {
		n, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil || n <= 0 {
			return byteRange{}, errBadRange
		}
		start := size - n
		if start < 0 {
			start = 0
		}
		return byteRange{start, size - 1}, nil
	}

	start, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil || start < 0 {
		return byteRange{}, errBadRange
	}
	end := size - 1
	if endStr != "" {
		end, err = strconv.ParseInt(endStr, 10, 64)
		if err != nil {
			return byteRange{}, errBadRange
		}
	}
	if start >= size {
		return byteRange{}, errUnsatisfiable
	}
	if end < start {
		return byteRange{}, errBadRange
	}
	if end >= size {
		end = size - 1
	}
	return byteRange{start, end}, nil
}

func pickFile(files []engine.File, requested, hint string) (engine.File, bool) {
	candidates := make([]engine.File, 0, len(files))
	for _, f := range files {
		if f.Length > 0 && !f.Pad {
			candidates = append(candidates, f)
		}
	}
	if len(candidates) == 0 {
		return engine.File{}, false
	}
	if hint != "" {
		want := strings.ToLower(path.Base(hint))
		for _, f := range candidates {
			if strings.ToLower(f.Name) == want || strings.ToLower(path.Base(f.Path)) == want {
				return f, true
			}
		}
	}
	if requested != "" {
		if idx, err := strconv.Atoi(requested); err == nil && idx >= 0 && idx < len(files) && files[idx].Length > 0 && !files[idx].Pad {
			return files[idx], true
		}
	}
	largest := candidates[0]
	for _, f := range candidates[1:] {
		if f.Length > largest.Length {
			largest = f
		}
	}
	return largest, true
}

func withTrackers(magnet string, trackers []string) string {
	if len(trackers) == 0 {
		return magnet
	}
	var b strings.Builder
	b.WriteString(magnet)
	for _, t := range trackers {
		if t == "" {
			continue
		}
		b.WriteString("&tr=")
		b.WriteString(url.QueryEscape(t))
	}
	return b.String()
}

func parseInfoHash(raw string) (string, bool) {
	m := strings.TrimSpace(raw)
	if !strings.HasPrefix(m, "magnet:?") {
		return "", false
	}
	u, err := url.Parse(m)
	if err != nil {
		return "", false
	}
	for _, xt := range u.Query()["xt"] {
		if !strings.HasPrefix(xt, "urn:btih:") {
			continue
		}
		h := strings.ToLower(strings.TrimPrefix(xt, "urn:btih:"))
		if len(h) == 40 || len(h) == 64 {
			return h, true
		}
	}
	return "", false
}

func validHash(h string) bool {
	if len(h) != 40 && len(h) != 64 {
		return false
	}
	for _, c := range h {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func proxyHostPort(raw string) (string, int) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "none", "off", "direct", "disabled":
		return "", 0
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", 0
	}
	port := 80
	if u.Port() != "" {
		if p, err := strconv.Atoi(u.Port()); err == nil {
			port = p
		}
	}
	return u.Hostname(), port
}

func clientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		if i := strings.IndexByte(xff, ','); i >= 0 {
			return strings.TrimSpace(xff[:i])
		}
		return strings.TrimSpace(xff)
	}
	if host, _, err := netSplitHostPort(r.RemoteAddr); err == nil {
		return host
	}
	return r.RemoteAddr
}

func netSplitHostPort(addr string) (string, string, error) {
	i := strings.LastIndexByte(addr, ':')
	if i < 0 {
		return addr, "", nil
	}
	return addr[:i], addr[i+1:], nil
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

type ipWindow struct {
	start int64
	count int
}

type ipLimiter struct {
	mu    sync.Mutex
	limit int
	m     map[string]*ipWindow
}

func (l *ipLimiter) allow(ip string, now int64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	w := l.m[ip]
	if w == nil || now-w.start >= 60 {
		l.m[ip] = &ipWindow{start: now, count: 1}
		return true
	}
	if w.count >= l.limit {
		return false
	}
	w.count++
	return true
}
