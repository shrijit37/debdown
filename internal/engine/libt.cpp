// C ABI shim over libtorrent-rasterbar. Keeping libtorrent in C++ and the HTTP
// server in Go gives us libtorrent's peer/streaming behaviour (piece deadlines,
// web seeds, fastresume) without pulling a second runtime into the container.
#include "libt.h"

#include <libtorrent/session.hpp>
#include <libtorrent/settings_pack.hpp>
#include <libtorrent/add_torrent_params.hpp>
#include <libtorrent/magnet_uri.hpp>
#include <libtorrent/torrent_handle.hpp>
#include <libtorrent/torrent_info.hpp>
#include <libtorrent/torrent_status.hpp>
#include <libtorrent/alert_types.hpp>
#include <libtorrent/download_priority.hpp>
#include <libtorrent/aux_/proxy_settings.hpp>

#include <cstdio>
#include <cstring>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

namespace lt = libtorrent;

struct LtSession {
  std::unique_ptr<lt::session> ses;
  lt::torrent_handle h;
  std::string save_path;
  std::string infohash;
  std::string last_error;
  bool initialized = false;
  std::vector<std::pair<int, int>> windows;
  int num_pieces = 0;
  int piece_length = 0;
};

// Metadata resolved from a magnet is tiny (~piece hashes) and survives session
// rotations, so a tmpfs-budget rollover does not trigger another DHT lookup.
static std::map<std::string, std::shared_ptr<lt::torrent_info>> g_meta;
static std::mutex g_meta_mu;

static void set_error(LtSession* s, const std::string& msg) {
  if (s) s->last_error = msg;
}

static void drain_alerts(LtSession* s) {
  if (!s || !s->ses) return;
  std::vector<lt::alert*> alerts;
  s->ses->pop_alerts(&alerts);
  for (lt::alert* a : alerts) {
    if (auto* e = lt::alert_cast<lt::torrent_error_alert>(a)) {
      set_error(s, e->error.message());
    } else if (auto* e = lt::alert_cast<lt::file_error_alert>(a)) {
      set_error(s, e->error.message());
    } else if (auto* e = lt::alert_cast<lt::metadata_failed_alert>(a)) {
      set_error(s, "metadata failed");
    } else if (auto* e = lt::alert_cast<lt::peer_disconnected_alert>(a)) {
      std::fprintf(stderr, "[peer] disconnect %s: %s\n",
                   e->endpoint.address().to_string().c_str(),
                   e->message().c_str());
    }
  }
}

extern "C" {

LtSession* lt_session_new(const char* save_path, int listen_port, int conn_limit,
                          const char* proxy_host, int proxy_port,
                          int proxy_tracker_conns, int proxy_peer_conns) {
  try {
    lt::settings_pack sp;
    sp.set_int(lt::settings_pack::alert_mask,
               lt::alert_category::error | lt::alert_category::storage |
                   lt::alert_category::peer);
    sp.set_str(lt::settings_pack::listen_interfaces,
               "0.0.0.0:" + std::to_string(listen_port));
    sp.set_int(lt::settings_pack::connections_limit, conn_limit);
    sp.set_int(lt::settings_pack::active_limit, 64);
    sp.set_int(lt::settings_pack::active_downloads, 8);
    sp.set_int(lt::settings_pack::peer_connect_timeout, 8);
    sp.set_int(lt::settings_pack::handshake_timeout, 8);
    sp.set_int(lt::settings_pack::request_timeout, 20);
    // A streaming window is often momentarily "finished" between the client's
    // range requests. libtorrent's defaults then treat every seed as
    // uninteresting and close the connection after ~60 s, so the next range
    // pays a full reconnect. Keep idle seed connections alive instead.
    sp.set_int(lt::settings_pack::inactivity_timeout, 3600);
    sp.set_bool(lt::settings_pack::close_redundant_connections, false);
    // We dial a whole scraped peer list at once; the defaults serialize these
    // behind a small half-open window, so a handful of dead peers can stall a
    // cold torrent for minutes.
    sp.set_int(lt::settings_pack::connection_speed, 200);
    sp.set_int(lt::settings_pack::max_failcount, 3);
    // Some seeds expose two ports behind one IP (NAT); WebTorrent uses both and
    // they materially raise throughput.
    sp.set_bool(lt::settings_pack::allow_multiple_connections_per_ip, true);
    sp.set_int(lt::settings_pack::mixed_mode_algorithm, lt::settings_pack::prefer_tcp);
    // Most healthy peers in this swarm require MSE/PE handshakes. libtorrent's
    // default "enabled" policy tries plaintext first and never retries with
    // encryption, so pin outgoing handshakes to encrypted.
    sp.set_int(lt::settings_pack::out_enc_policy, lt::settings_pack::pe_forced);
    sp.set_int(lt::settings_pack::in_enc_policy, lt::settings_pack::pe_enabled);
    sp.set_int(lt::settings_pack::allowed_enc_level, lt::settings_pack::pe_both);
    sp.set_bool(lt::settings_pack::enable_dht, true);
    sp.set_int(lt::settings_pack::aio_threads, 4);
    sp.set_int(lt::settings_pack::max_queued_disk_bytes, 256 * 1024 * 1024);
    // Streaming wants a deep request pipeline: pieces are 16 MiB, so the
    // defaults (a 3 s queue and a few hundred requests) starve fast seeds.
    sp.set_int(lt::settings_pack::max_out_request_queue, 2000);
    sp.set_int(lt::settings_pack::max_allowed_in_request_queue, 2000);
    sp.set_int(lt::settings_pack::request_queue_time, 1);
    sp.set_int(lt::settings_pack::piece_timeout, 5);
    // uTP is only safe without an HTTP CONNECT proxy (uTP is UDP and would
    // bypass it). Direct mode is the production path, and a large share of
    // rutracker peers are uTP-first, so enable it there.
    bool use_proxy = (proxy_host && proxy_host[0] && proxy_port > 0);
    sp.set_bool(lt::settings_pack::enable_outgoing_utp, !use_proxy);
    sp.set_bool(lt::settings_pack::enable_incoming_utp, !use_proxy);

    auto ses = std::make_unique<lt::session>(sp);

    if (proxy_host && proxy_host[0] && proxy_port > 0) {
      lt::proxy_settings ps;
      ps.type = lt::settings_pack::http;
      ps.hostname = proxy_host;
      ps.port = static_cast<std::uint16_t>(proxy_port);
      ps.proxy_peer_connections = proxy_peer_conns != 0;
      ps.proxy_tracker_connections = proxy_tracker_conns != 0;
      ps.proxy_hostnames = false;
      ses->set_proxy(ps);
    }

    auto* s = new LtSession();
    s->ses = std::move(ses);
    s->save_path = save_path ? save_path : "/cache";
    return s;
  } catch (const std::exception&) {
    return nullptr;
  } catch (...) {
    return nullptr;
  }
}

void lt_session_free(LtSession* s) {
  if (!s) return;
  s->h = lt::torrent_handle();
  s->ses.reset();
  delete s;
}

int lt_add_magnet(LtSession* s, const char* uri, const char* infohash) {
  if (!s || !s->ses || !uri) return -1;
  try {
    lt::error_code ec;
    lt::add_torrent_params atp = lt::parse_magnet_uri(std::string(uri), ec);
    if (ec) {
      set_error(s, "parse_magnet_uri: " + ec.message());
      return -1;
    }

    std::string hash = infohash ? infohash : "";
    if (!hash.empty()) {
      std::lock_guard<std::mutex> lock(g_meta_mu);
      auto it = g_meta.find(hash);
      if (it != g_meta.end()) atp.ti = it->second;
    }

    atp.save_path = s->save_path;
    atp.storage_mode = lt::storage_mode_sparse;
    atp.flags &= ~lt::torrent_flags::paused;
    atp.flags &= ~lt::torrent_flags::auto_managed;

    s->h = s->ses->add_torrent(atp, ec);
    if (ec) {
      set_error(s, "add_torrent: " + ec.message());
      return -1;
    }
    s->h.set_upload_limit(0);
    s->h.set_download_limit(0);
    s->infohash = hash;
    s->last_error.clear();
    s->initialized = false;
    s->windows.clear();
    return 0;
  } catch (const std::exception& e) {
    set_error(s, std::string("add_magnet exception: ") + e.what());
    return -1;
  } catch (...) {
    set_error(s, "add_magnet exception");
    return -1;
  }
}

int lt_status(LtSession* s, LtStatus* out) {
  if (!s || !out) return -1;
  std::memset(out, 0, sizeof(*out));
  if (!s->h.is_valid()) {
    std::snprintf(out->error, sizeof(out->error), "%s",
                  s->last_error.empty() ? "no torrent" : s->last_error.c_str());
    out->has_error = 1;
    return -1;
  }
  try {
    drain_alerts(s);

    lt::torrent_status st = s->h.status(lt::torrent_handle::query_accurate_download_counters);
    out->has_metadata = st.has_metadata ? 1 : 0;
    // torrent_status::num_pieces is the number *downloaded*, not the total.
    out->downloaded_pieces = st.num_pieces;
    out->num_peers = st.num_peers;
    out->num_seeds = st.num_seeds;
    out->download_rate = st.download_rate;
    // total_wanted_done tracks only the *currently wanted* pieces, so it drops
    // when the streaming window moves. Cache accounting needs the cumulative
    // payload bytes received in this session.
    out->downloaded = st.total_payload_download;
    out->uploaded = st.total_upload;
    out->progress = st.progress;
    out->state = static_cast<int>(st.state);
    out->is_finished = st.is_finished ? 1 : 0;
    out->is_seeding = st.is_seeding ? 1 : 0;

    std::shared_ptr<const lt::torrent_info> ti = s->h.torrent_file();
    if (ti) {
      out->piece_length = ti->piece_length();
      out->total_size = ti->total_size();
      out->num_pieces = ti->num_pieces();
    }

    if (st.has_metadata && !s->initialized && ti) {
      {
        std::lock_guard<std::mutex> lock(g_meta_mu);
        g_meta[s->infohash] = std::const_pointer_cast<lt::torrent_info>(ti);
      }
      s->num_pieces = ti->num_pieces();
      s->piece_length = ti->piece_length();
      // Nothing downloads until a stream asks for it.
      for (int i = 0; i < s->num_pieces; ++i) {
        s->h.piece_priority(lt::piece_index_t(i), lt::dont_download);
      }
      s->initialized = true;
    }

    if (!s->last_error.empty()) {
      out->has_error = 1;
      std::snprintf(out->error, sizeof(out->error), "%s", s->last_error.c_str());
    }
    return 0;
  } catch (const std::exception& e) {
    set_error(s, std::string("status exception: ") + e.what());
    std::snprintf(out->error, sizeof(out->error), "%s", s->last_error.c_str());
    out->has_error = 1;
    return -1;
  } catch (...) {
    set_error(s, "status exception");
    std::snprintf(out->error, sizeof(out->error), "%s", s->last_error.c_str());
    out->has_error = 1;
    return -1;
  }
}

const char* lt_last_error(LtSession* s) {
  return s ? s->last_error.c_str() : "null session";
}

int lt_file_count(LtSession* s) {
  if (!s || !s->h.is_valid()) return 0;
  try {
    auto ti = s->h.torrent_file();
    return ti ? ti->files().num_files() : 0;
  } catch (...) {
    return 0;
  }
}

int lt_file_info(LtSession* s, int index, LtFile* out) {
  if (!s || !out || !s->h.is_valid()) return -1;
  try {
    auto ti = s->h.torrent_file();
    if (!ti) return -1;
    auto const& fs = ti->files();
    if (index < 0 || index >= fs.num_files()) return -1;
    lt::file_index_t fi(index);
    std::memset(out, 0, sizeof(*out));
    out->index = index;
    out->offset = fs.file_offset(fi);
    out->length = fs.file_size(fi);
    out->is_pad = fs.pad_file_at(fi) ? 1 : 0;
    std::string path = fs.file_path(fi);
    std::string name = path;
    auto slash = name.find_last_of('/');
    if (slash != std::string::npos) name = name.substr(slash + 1);
    std::snprintf(out->path, sizeof(out->path), "%s", path.c_str());
    std::snprintf(out->name, sizeof(out->name), "%s", name.c_str());
    return 0;
  } catch (...) {
    return -1;
  }
}

// lt_set_windows applies the union of every live reader's window. A torrent can
// have several concurrent HTTP range readers (Hydra opens one per file chunk),
// and a single "current window" made them cancel each other's piece requests,
// which caused peers to disconnect. n == 0 clears all priorities.
int lt_set_windows(LtSession* s, const int* starts, const int* ends, int n,
                   int immediate_pieces) {
  if (!s || !s->h.is_valid() || !s->initialized) return -1;
  try {
    if (immediate_pieces < 1) immediate_pieces = 1;
    std::vector<std::pair<int, int>> next;
    for (int i = 0; i < n; ++i) {
      int a = starts[i];
      int b = ends[i];
      if (a < 0) a = 0;
      if (b >= s->num_pieces) b = s->num_pieces - 1;
      if (b < a) continue;
      next.emplace_back(a, b);
    }

    auto in_next = [&next](int p) {
      for (auto const& r : next) {
        if (p >= r.first && p <= r.second) return true;
      }
      return false;
    };

    // Drop pieces that were wanted by an older reader but not by any live one.
    for (auto const& w : s->windows) {
      for (int p = w.first; p <= w.second; ++p) {
        if (!in_next(p)) {
          s->h.piece_priority(lt::piece_index_t(p), lt::dont_download);
          s->h.reset_piece_deadline(lt::piece_index_t(p));
        }
      }
    }

    for (auto const& r : next) {
      for (int p = r.first; p <= r.second; ++p) {
        s->h.piece_priority(lt::piece_index_t(p), lt::top_priority);
        int offset = p - r.first;
        int delay = offset < immediate_pieces ? 0 : offset * 150;
        if (delay > 60000) delay = 60000;
        s->h.set_piece_deadline(lt::piece_index_t(p), delay,
                                lt::torrent_handle::alert_when_available);
      }
    }

    s->windows = std::move(next);
    return 0;
  } catch (const std::exception& e) {
    set_error(s, std::string("set_windows exception: ") + e.what());
    return -1;
  } catch (...) {
    return -1;
  }
}

int lt_set_window(LtSession* s, int start_piece, int end_piece, int immediate_pieces) {
  return lt_set_windows(s, &start_piece, &end_piece, 1, immediate_pieces);
}

int lt_connect_peer(LtSession* s, const char* ip, int port) {
  if (!s || !s->h.is_valid() || !ip) return -1;
  try {
    lt::error_code ec;
    auto addr = lt::make_address(ip, ec);
    if (ec) return -1;
    s->h.connect_peer(lt::tcp::endpoint(addr, static_cast<std::uint16_t>(port)),
                      lt::peer_info::tracker, {});
    return 0;
  } catch (...) {
    return -1;
  }
}

void lt_force_recheck(LtSession* s) {
  if (!s || !s->h.is_valid()) return;
  try { s->h.force_recheck(); } catch (...) {}
}

void lt_flush_cache(LtSession* s) {
  if (!s || !s->h.is_valid()) return;
  try { s->h.flush_cache(); } catch (...) {}
}

int lt_have_piece(LtSession* s, int piece) {
  if (!s || !s->h.is_valid() || piece < 0) return 0;
  try {
    return s->h.have_piece(lt::piece_index_t(piece)) ? 1 : 0;
  } catch (...) {
    return 0;
  }
}

int lt_is_initialized(LtSession* s) {
  return (s && s->initialized) ? 1 : 0;
}

int64_t lt_downloaded(LtSession* s) {
  if (!s || !s->h.is_valid()) return 0;
  try {
    auto st = s->h.status(lt::torrent_handle::query_accurate_download_counters);
    return st.total_payload_download;
  } catch (...) {
    return 0;
  }
}

}  // extern "C"
