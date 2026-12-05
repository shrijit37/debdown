package engine

/*
#cgo CXXFLAGS: -std=c++17 -O2
#cgo LDFLAGS: -ltorrent-rasterbar -lstdc++ -pthread
#include <stdlib.h>
#include "libt.h"
*/
import "C"

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync"
	"unsafe"
)

// Options controls one libtorrent session.
type Options struct {
	SavePath      string
	ListenPort    int
	ConnLimit     int
	ProxyHost     string
	ProxyPort     int
	ProxyTrackers bool
	ProxyPeers    bool
}

// Status is a point-in-time view of the active torrent.
type Status struct {
	HasMetadata      bool
	Error            string
	NumPieces        int
	DownloadedPieces int
	PieceLength      int
	TotalSize        int64
	NumPeers         int
	NumSeeds         int
	DownloadRate     int64
	Downloaded       int64
	Uploaded         int64
	Progress         float64
	State            int
	Finished         bool
	Seeding          bool
}

// File is one file inside the torrent. Offset is the global byte offset.
type File struct {
	Index  int
	Offset int64
	Length int64
	Pad    bool
	Path   string
	Name   string
}

// Session owns one libtorrent session and its single active torrent.
type Session struct {
	mu       sync.Mutex
	ptr      *C.LtSession
	savePath string
}

// New creates a libtorrent session. When ProxyHost is set every peer and HTTP
// tracker connection is tunnelled through that HTTP CONNECT proxy.
func New(o Options) (*Session, error) {
	cpath := C.CString(o.SavePath)
	defer C.free(unsafe.Pointer(cpath))

	var chost *C.char
	if o.ProxyHost != "" {
		chost = C.CString(o.ProxyHost)
		defer C.free(unsafe.Pointer(chost))
	}

	p := C.lt_session_new(
		cpath,
		C.int(o.ListenPort),
		C.int(o.ConnLimit),
		chost,
		C.int(o.ProxyPort),
		b2i(o.ProxyTrackers),
		b2i(o.ProxyPeers),
	)
	if p == nil {
		return nil, errors.New("could not create libtorrent session")
	}
	return &Session{ptr: p, savePath: o.SavePath}, nil
}

// Add starts a magnet download. infohash keys the in-process metadata cache.
func (s *Session) Add(uri, infohash string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr == nil {
		return errors.New("session closed")
	}
	cu := C.CString(uri)
	defer C.free(unsafe.Pointer(cu))
	ch := C.CString(infohash)
	defer C.free(unsafe.Pointer(ch))
	if C.lt_add_magnet(s.ptr, cu, ch) != 0 {
		return fmt.Errorf("libtorrent: %s", C.GoString(C.lt_last_error(s.ptr)))
	}
	return nil
}

// Status refreshes and returns the torrent status.
func (s *Session) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr == nil {
		return Status{Error: "session closed"}
	}
	var cs C.LtStatus
	C.lt_status(s.ptr, &cs)

	st := Status{
		HasMetadata:      cs.has_metadata != 0,
		NumPieces:        int(cs.num_pieces),
		DownloadedPieces: int(cs.downloaded_pieces),
		PieceLength:      int(cs.piece_length),
		TotalSize:        int64(cs.total_size),
		NumPeers:         int(cs.num_peers),
		NumSeeds:         int(cs.num_seeds),
		DownloadRate:     int64(cs.download_rate),
		Downloaded:       int64(cs.downloaded),
		Uploaded:         int64(cs.uploaded),
		Progress:         float64(cs.progress),
		State:            int(cs.state),
		Finished:         cs.is_finished != 0,
		Seeding:          cs.is_seeding != 0,
	}
	if cs.has_error != 0 {
		st.Error = C.GoString((*C.char)(unsafe.Pointer(&cs.error[0])))
	}
	return st
}

// Files lists the torrent's files in metadata order.
func (s *Session) Files() []File {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr == nil {
		return nil
	}
	n := int(C.lt_file_count(s.ptr))
	if n <= 0 {
		return nil
	}
	files := make([]File, 0, n)
	for i := 0; i < n; i++ {
		var cf C.LtFile
		if C.lt_file_info(s.ptr, C.int(i), &cf) != 0 {
			continue
		}
		files = append(files, File{
			Index:  i,
			Offset: int64(cf.offset),
			Length: int64(cf.length),
			Pad:    cf.is_pad != 0,
			Path:   C.GoString((*C.char)(unsafe.Pointer(&cf.path[0]))),
			Name:   C.GoString((*C.char)(unsafe.Pointer(&cf.name[0]))),
		})
	}
	return files
}

// SetWindow makes [start, end] the only pieces worth downloading, with the first
// immediate pieces requested right now and the rest paced sequentially.
func (s *Session) SetWindow(start, end, immediate int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr == nil {
		return false
	}
	return C.lt_set_window(s.ptr, C.int(start), C.int(end), C.int(immediate)) == 0
}

// SetWindows applies the union of every live reader's window. Pieces outside
// the union are demoted, so several concurrent ranges share the swarm instead
// of cancelling each other.
func (s *Session) SetWindows(starts, ends []int, immediate int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr == nil {
		return false
	}
	cs := make([]C.int, len(starts))
	ce := make([]C.int, len(ends))
	for i := range starts {
		cs[i] = C.int(starts[i])
		ce[i] = C.int(ends[i])
	}
	var sp, ep *C.int
	if len(cs) > 0 {
		sp = &cs[0]
		ep = &ce[0]
	}
	return C.lt_set_windows(s.ptr, sp, ep, C.int(len(cs)), C.int(immediate)) == 0
}

// ConnectPeers dials peers discovered by an out-of-band tracker announce.
func (s *Session) ConnectPeers(peers []string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr == nil {
		return 0
	}
	n := 0
	for _, p := range peers {
		host, portStr, err := net.SplitHostPort(p)
		if err != nil {
			continue
		}
		port, err := strconv.Atoi(portStr)
		if err != nil || port <= 0 || port > 65535 {
			continue
		}
		cip := C.CString(host)
		ok := C.lt_connect_peer(s.ptr, cip, C.int(port)) == 0
		C.free(unsafe.Pointer(cip))
		if ok {
			n++
		}
	}
	return n
}

// ForceRecheck makes libtorrent re-read the payload, so pieces whose bytes were
// punched out of the cache file are marked missing and can be downloaded again.
func (s *Session) ForceRecheck() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr != nil {
		C.lt_force_recheck(s.ptr)
	}
}

// FlushCache asks libtorrent to write its pending blocks out before the caller
// punches holes in the payload file.
func (s *Session) FlushCache() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr != nil {
		C.lt_flush_cache(s.ptr)
	}
}

// Checking reports whether libtorrent is still hashing the payload.
func (s *Session) Checking() bool {
	st := s.Status()
	return st.State == 0 || st.State == 1 || st.State == 6 || st.State == 7
}

// HavePiece reports whether a piece is downloaded and hash-verified.
func (s *Session) HavePiece(piece int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr == nil {
		return false
	}
	return C.lt_have_piece(s.ptr, C.int(piece)) != 0
}

// Initialized becomes true once metadata is present and priorities are set.
func (s *Session) Initialized() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr == nil {
		return false
	}
	return C.lt_is_initialized(s.ptr) != 0
}

// Downloaded is the number of verified payload bytes in this session.
func (s *Session) Downloaded() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr == nil {
		return 0
	}
	return int64(C.lt_downloaded(s.ptr))
}

// SavePath is the libtorrent save_path for this session.
func (s *Session) SavePath() string { return s.savePath }

// Close tears down the session. Files on disk are not removed here.
func (s *Session) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptr != nil {
		C.lt_session_free(s.ptr)
		s.ptr = nil
	}
}

func b2i(b bool) C.int {
	if b {
		return 1
	}
	return 0
}
