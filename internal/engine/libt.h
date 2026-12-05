#ifndef DEBDOWN_LIBT_H
#define DEBDOWN_LIBT_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct LtSession LtSession;

typedef struct {
  int has_metadata;
  int has_error;
  char error[512];
  int num_pieces;          /* total pieces in the torrent */
  int downloaded_pieces;   /* pieces this client has verified */
  int piece_length;
  int64_t total_size;
  int num_peers;
  int num_seeds;
  int64_t download_rate;
  int64_t downloaded;
  int64_t uploaded;
  double progress;
  int state;
  int is_finished;
  int is_seeding;
  int is_paused;
} LtStatus;

typedef struct {
  int index;
  int64_t offset;
  int64_t length;
  int is_pad;
  char path[1024];
  char name[256];
} LtFile;

/* Create a session. proxy_host may be NULL to disable the proxy. */
LtSession* lt_session_new(const char* save_path, int listen_port, int conn_limit,
                          const char* proxy_host, int proxy_port,
                          int proxy_tracker_conns, int proxy_peer_conns);
void lt_session_free(LtSession* s);

/* Add a magnet URI. infohash is the 40/64-hex key used for the in-process
 * metadata cache so a rotation re-adds instantly. Returns 0 on success. */
int lt_add_magnet(LtSession* s, const char* uri, const char* infohash);
int lt_status(LtSession* s, LtStatus* out);
const char* lt_last_error(LtSession* s);

int lt_file_count(LtSession* s);
int lt_file_info(LtSession* s, int index, LtFile* out);

/* Prioritize and deadline pieces [start, end], with the first immediate_pieces
 * requested immediately. Everything outside the previous window is dropped. */
int lt_set_window(LtSession* s, int start_piece, int end_piece, int immediate_pieces);
/* Apply the union of all live reader windows. n == 0 clears every priority. */
int lt_set_windows(LtSession* s, const int* starts, const int* ends, int n,
                   int immediate_pieces);
/* Ask libtorrent to dial a peer we discovered out-of-band (tracker scrape). */
int lt_connect_peer(LtSession* s, const char* ip, int port);
/* Force libtorrent to re-read the payload and drop evicted pieces. */
void lt_force_recheck(LtSession* s);
/* Flush libtorrent's disk write cache before punching holes. */
void lt_flush_cache(LtSession* s);
int lt_have_piece(LtSession* s, int piece);
int lt_is_initialized(LtSession* s);
int64_t lt_downloaded(LtSession* s);

#ifdef __cplusplus
}
#endif

#endif
