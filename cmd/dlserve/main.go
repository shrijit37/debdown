package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/shrijit37/debdown/internal/api"
)

func main() {
	cfg := configFromEnv()

	handler := api.New(cfg)

	srv := &http.Server{
		Addr:              fmt.Sprintf("0.0.0.0:%d", cfg.Port),
		Handler:           handler.Handler(),
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}

	go func() {
		log.Printf("dlserve listening on %s (libtorrent, cache=%s, ws=%s)", srv.Addr, cfg.CacheRoot, cfg.WSBaseURL)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("listen: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}

func configFromEnv() api.Config {
	cacheRoot := envString("CACHE_ROOT", "/cache")
	jsonBase := strings.TrimRight(envString("JSON_BASE_URL", "https://dl.shrijit.tech"), "/")
	wsBase := strings.TrimRight(envString("WS_BASE_URL", jsonBase), "/")

	return api.Config{
		Port:            envInt("PORT", 3100),
		CacheRoot:       cacheRoot,
		MaxCacheBytes:   envInt64("MAX_CACHE_BYTES", 5*1024*1024*1024),
		PrefetchPieces:  envInt("PREFETCH_PIECES", 24),
		ImmediatePieces: envInt("IMMEDIATE_PIECES", 16),
		MaxConns:        envInt("MAX_CONNS", 1000),
		MaxWebseedConns: envInt("MAX_WEBSEED_CONNS", 24),
		WebseedPerIP:    envInt("WEBSEED_PER_IP", 16),
		EvictKeepBehind: envInt("EVICT_KEEP_BEHIND_PIECES", 32),
		// Direct peer TCP is both faster and more robust here than tunnelling
		// through the host egress relay; set PROXY_URL only to opt in.
		ProxyURL:        envString("PROXY_URL", "none"),
		TorrentPort:     envInt("TORRENT_LISTEN_PORT", 6881),
		MetadataTimeout: time.Duration(envInt("METADATA_TIMEOUT_MS", 30000)) * time.Millisecond,
		PieceTimeout:    time.Duration(envInt("PIECE_TIMEOUT_MS", 90000)) * time.Millisecond,
		MaxConcurrency:  envInt("MAX_CONCURRENCY", 1),
		PerIPLimit:      envInt("PER_IP_LIMIT", 2),
		RateLimitPerMin: envInt("RATE_LIMIT_PER_MIN", 30),
		MaxSizeBytes:    envInt64("MAX_SIZE_BYTES", 30*1024*1024*1024),
		WebseedIdleTTL:  time.Duration(envInt("WEBSEED_IDLE_TTL_MS", 600000)) * time.Millisecond,
		SourceJSONURL:   envString("SOURCE_JSON_URL", "https://wkeynhk.online/rutrackerlinux.json"),
		JSONBaseURL:     jsonBase,
		WSBaseURL:       wsBase,
		Trackers:        splitList(envString("TRACKERS", defaultTrackers)),
		RotateInterval:  time.Duration(envInt("ROTATE_INTERVAL_MS", 10000)) * time.Millisecond,
	}
}

const defaultTrackers = "udp://tracker.opentrackr.org:1337/announce," +
	"udp://open.stealth.si:80/announce," +
	"udp://tracker.torrent.eu.org:451/announce," +
	"udp://tracker.dler.org:6969/announce," +
	"udp://exodus.desync.com:6969/announce," +
	"udp://tracker.leechers-paradise.org:6969/announce," +
	"udp://tracker.coppersurfer.tk:6969/announce," +
	"udp://p4p.arenabg.com:1337/announce," +
	"udp://tracker.internetwarriors.net:1337/announce," +
	"http://bt4.t-ru.org/ann?magnet"

func envString(name, def string) string {
	if v := strings.TrimSpace(os.Getenv(name)); v != "" {
		return v
	}
	return def
}

func envInt(name string, def int) int {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return def
	}
	return n
}

func envInt64(name string, def int64) int64 {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return def
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n <= 0 {
		return def
	}
	return n
}

func splitList(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}
