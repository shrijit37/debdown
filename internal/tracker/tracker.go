// Package tracker performs one-shot BEP 15 (UDP) and HTTP tracker announces so
// the streaming service can hand libtorrent a fresh peer list immediately.
//
// libtorrent's own announce path works, but a public tracker often returns a
// large set of stale peers. Connecting to them serially can leave a cold
// torrent stuck at one slow peer for a minute or more. Scraping every tracker
// in parallel and dialing all of the returned peers collapses that to a few
// seconds and finds the encrypted-handshake seeds that actually serve data.
package tracker

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Announce is the state sent to a tracker.
type Announce struct {
	InfoHash [20]byte
	PeerID   [20]byte
	Port     int
	Left     int64
}

var httpClient = &http.Client{Timeout: 8 * time.Second}

// NewPeerID returns a random Azureus-style peer id with a debdown prefix.
func NewPeerID() [20]byte {
	var id [20]byte
	copy(id[:], "-DD0001-")
	_, _ = rand.Read(id[8:])
	return id
}

// Fetch announces to every tracker concurrently and returns deduplicated
// "ip:port" peers. Individual tracker failures are ignored.
func Fetch(ctx context.Context, trackers []string, a Announce) []string {
	var mu sync.Mutex
	seen := make(map[string]struct{}, 256)
	sem := make(chan struct{}, 12)
	var wg sync.WaitGroup

	for _, raw := range trackers {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		raw := raw
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			cctx, cancel := context.WithTimeout(ctx, 7*time.Second)
			defer cancel()

			var (
				peers []string
				err   error
			)
			low := strings.ToLower(raw)
			switch {
			case strings.HasPrefix(low, "udp://"):
				peers, err = announceUDP(cctx, raw, a)
			case strings.HasPrefix(low, "http://"), strings.HasPrefix(low, "https://"):
				peers, err = announceHTTP(cctx, raw, a)
			default:
				return
			}
			if err != nil || len(peers) == 0 {
				return
			}
			mu.Lock()
			for _, p := range peers {
				if _, ok := seen[p]; !ok {
					seen[p] = struct{}{}
				}
			}
			mu.Unlock()
		}()
	}
	wg.Wait()

	out := make([]string, 0, len(seen))
	for p := range seen {
		out = append(out, p)
	}
	return out
}

func announceUDP(ctx context.Context, raw string, a Announce) ([]string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return nil, errors.New("invalid udp tracker url")
	}
	raddr, err := net.ResolveUDPAddr("udp4", u.Host)
	if err != nil {
		return nil, err
	}
	conn, err := net.DialUDP("udp4", nil, raddr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}

	var txid [4]byte
	_, _ = rand.Read(txid[:])

	connect := make([]byte, 16)
	binary.BigEndian.PutUint64(connect[0:8], 0x41727101980)
	binary.BigEndian.PutUint32(connect[8:12], 0) // action: connect
	copy(connect[12:16], txid[:])
	if _, err := conn.Write(connect); err != nil {
		return nil, err
	}

	buf := make([]byte, 2048)
	n, err := conn.Read(buf)
	if err != nil {
		return nil, err
	}
	if n < 16 || binary.BigEndian.Uint32(buf[0:4]) != 0 || !bytesEqual(buf[4:8], txid[:]) {
		return nil, errors.New("bad connect response")
	}
	connID := make([]byte, 8)
	copy(connID, buf[8:16])

	announce := make([]byte, 98)
	copy(announce[0:8], connID)
	binary.BigEndian.PutUint32(announce[8:12], 1) // action: announce
	_, _ = rand.Read(txid[:])
	copy(announce[12:16], txid[:])
	copy(announce[16:36], a.InfoHash[:])
	copy(announce[36:56], a.PeerID[:])
	binary.BigEndian.PutUint64(announce[56:64], 0)                        // downloaded
	binary.BigEndian.PutUint64(announce[64:72], uint64(max64(a.Left, 0))) // left
	binary.BigEndian.PutUint64(announce[72:80], 0)                        // uploaded
	binary.BigEndian.PutUint32(announce[80:84], 0)                        // event: none
	binary.BigEndian.PutUint32(announce[84:88], 0)                        // ip
	var key [4]byte
	_, _ = rand.Read(key[:])
	copy(announce[88:92], key[:])
	binary.BigEndian.PutUint32(announce[92:96], 0xffffffff) // num_want: -1
	binary.BigEndian.PutUint16(announce[96:98], uint16(a.Port))
	if _, err := conn.Write(announce); err != nil {
		return nil, err
	}

	n, err = conn.Read(buf)
	if err != nil {
		return nil, err
	}
	if n < 20 || binary.BigEndian.Uint32(buf[0:4]) != 1 || !bytesEqual(buf[4:8], txid[:]) {
		return nil, errors.New("bad announce response")
	}
	return compact4(buf[20:n]), nil
}

func announceHTTP(ctx context.Context, raw string, a Announce) ([]string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, err
	}
	q := u.Query()
	q.Set("info_hash", string(a.InfoHash[:]))
	q.Set("peer_id", string(a.PeerID[:]))
	q.Set("port", strconv.Itoa(a.Port))
	q.Set("uploaded", "0")
	q.Set("downloaded", "0")
	q.Set("left", strconv.FormatInt(max64(a.Left, 0), 10))
	q.Set("compact", "1")
	q.Set("numwant", "200")
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "debdown/1.0")
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("tracker HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, err
	}
	return parseBencodedPeers(body)
}

func parseBencodedPeers(body []byte) ([]string, error) {
	v, _, err := decodeBencode(body, 0)
	if err != nil {
		return nil, err
	}
	root, ok := v.(map[string]interface{})
	if !ok {
		return nil, errors.New("tracker response is not a dict")
	}
	var out []string
	switch peers := root["peers"].(type) {
	case string:
		out = append(out, compact4([]byte(peers))...)
	case []interface{}:
		for _, item := range peers {
			d, ok := item.(map[string]interface{})
			if !ok {
				continue
			}
			ip, _ := d["ip"].(string)
			port, _ := d["port"].(int64)
			if ip == "" || port <= 0 || port > 65535 {
				continue
			}
			out = append(out, net.JoinHostPort(ip, strconv.FormatInt(port, 10)))
		}
	}
	if peers6, ok := root["peers6"].(string); ok {
		out = append(out, compact6([]byte(peers6))...)
	}
	return out, nil
}

func compact4(b []byte) []string {
	out := make([]string, 0, len(b)/6)
	for i := 0; i+6 <= len(b); i += 6 {
		ip := net.IPv4(b[i], b[i+1], b[i+2], b[i+3]).String()
		port := binary.BigEndian.Uint16(b[i+4 : i+6])
		if port == 0 {
			continue
		}
		out = append(out, net.JoinHostPort(ip, strconv.Itoa(int(port))))
	}
	return out
}

func compact6(b []byte) []string {
	out := make([]string, 0, len(b)/18)
	for i := 0; i+18 <= len(b); i += 18 {
		ip := net.IP(b[i : i+16]).String()
		port := binary.BigEndian.Uint16(b[i+16 : i+18])
		if port == 0 {
			continue
		}
		out = append(out, net.JoinHostPort(ip, strconv.Itoa(int(port))))
	}
	return out
}

// decodeBencode is a minimal bencode reader sufficient for tracker responses.
func decodeBencode(b []byte, i int) (interface{}, int, error) {
	if i >= len(b) {
		return nil, i, io.ErrUnexpectedEOF
	}
	switch b[i] {
	case 'i':
		end := bytesIndexByte(b, i+1, 'e')
		if end < 0 {
			return nil, i, errors.New("unterminated int")
		}
		n, err := strconv.ParseInt(string(b[i+1:end]), 10, 64)
		if err != nil {
			return nil, i, err
		}
		return n, end + 1, nil
	case 'l':
		i++
		var list []interface{}
		for i < len(b) && b[i] != 'e' {
			v, next, err := decodeBencode(b, i)
			if err != nil {
				return nil, i, err
			}
			list = append(list, v)
			i = next
		}
		if i >= len(b) {
			return nil, i, io.ErrUnexpectedEOF
		}
		return list, i + 1, nil
	case 'd':
		i++
		dict := make(map[string]interface{})
		for i < len(b) && b[i] != 'e' {
			k, next, err := decodeBencode(b, i)
			if err != nil {
				return nil, i, err
			}
			ks, ok := k.(string)
			if !ok {
				return nil, i, errors.New("non-string dict key")
			}
			v, next2, err := decodeBencode(b, next)
			if err != nil {
				return nil, i, err
			}
			dict[ks] = v
			i = next2
		}
		if i >= len(b) {
			return nil, i, io.ErrUnexpectedEOF
		}
		return dict, i + 1, nil
	default:
		if b[i] < '0' || b[i] > '9' {
			return nil, i, errors.New("invalid bencode token")
		}
		colon := bytesIndexByte(b, i, ':')
		if colon < 0 {
			return nil, i, errors.New("unterminated string length")
		}
		n, err := strconv.Atoi(string(b[i:colon]))
		if err != nil || n < 0 || colon+1+n > len(b) {
			return nil, i, errors.New("invalid string length")
		}
		return string(b[colon+1 : colon+1+n]), colon + 1 + n, nil
	}
}

func bytesIndexByte(b []byte, from int, c byte) int {
	for i := from; i < len(b); i++ {
		if b[i] == c {
			return i
		}
	}
	return -1
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
