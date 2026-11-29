// Copyright 2026 Kevin Ahrendt
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// TEMPORARY DEBUG (branches debug/time-reply-latency, debug/time-sync-tai): times one server/time
// from its stamp to the kernel's acceptance of its bytes, and logs each exchange for the TAI
// time-sync test. Not for merging.

#pragma once

#include <cstddef>
#include <cstdint>

namespace sendspin::server {

/// @brief Where a reported send time came from: the NIC, the driver (kernel software stamp), the
/// qdisc (scheduler stamp), or the application's clock when send() returned
enum class TxStampKind : uint8_t { NONE, HW, SW, SCHED, APP };

/// @brief The log's name for kind: hw, sw, sched, app or none
const char* to_string(TxStampKind kind);

/// @brief Instants (now_us()) along one server/time's way out
struct TimeReplyTrace {
    int64_t stamp_us{0};      // server_transmitted taken (core)
    int64_t built_us{0};      // JSON built (core)
    int64_t encrypted_us{0};  // Noise encryption done (core)
    int64_t batched_us{0};    // copied into the connection's write batch (core)
    int64_t posted_us{0};     // write posted to the network thread (core)
    int64_t net_start_us{0};  // network thread runs the write (network)
    int64_t issue_us{0};      // async_write of the time reply's frame begins (network)
    int64_t issued_us{0};     // that async_write initiation returned, its send() attempted
    int64_t done_us{0};       // its completion handler runs (network)
    size_t frame_index{0};    // frames ahead of it in the same write
    size_t bytes_before{0};   // their bytes
    int unsent_bytes{-1};     // SO_NWRITE at completion (macOS), else -1
    // Linux SO_TIMESTAMPING, converted to now_us(); 0 when not reported
    int64_t sched_us{0};       // SCM_TSTAMP_SCHED: entered the qdisc
    int64_t sw_tx_us{0};       // SCM_TSTAMP_SND, software: the driver took it
    int64_t hw_tx_us{0};       // SCM_TSTAMP_SND, hardware: the NIC sent it (PHC as system time)
    int64_t request_rx_us{0};  // the client/time's server_received, as the session saw it
    int64_t rx_app_us{0};      // network thread's stamp at the read completion
    int64_t rx_sw_us{0};       // kernel software receive stamp of the read's last segment
    int64_t rx_hw_us{0};       // NIC receive stamp
    bool rx_buffered{false};   // the request came out of Beast's buffer with no read of its own
    bool key_mismatch{false};  // a send stamp's byte key was not the reply's last byte
    // The exchange, for the [tsync] line
    int64_t client_transmitted{0};             // the request's client_transmitted, its id
    bool asked_interleaved{false};             // the request asked for interleaved mode
    bool carried_previous{false};              // the reply carried "previous"
    int64_t prev_client_transmitted{0};        // previous.client_transmitted
    int64_t prev_server_transmitted{0};        // previous.server_transmitted (the T3 on the wire)
    TxStampKind prev_kind{TxStampKind::NONE};  // where that T3 came from
};

/// @brief A send time and where it came from
struct BestTx {
    int64_t us{0};
    TxStampKind kind{TxStampKind::NONE};
};

/// @brief The send time the next interleaved reply reports: software, else sched, else
/// issued_us; hardware first with SENDSPIN_DEBUG_PROTOCOL_HW=1
BestTx debug_best_tx(const TimeReplyTrace& trace);

/// @brief Counts audio chunk bytes taken for sending, for the summary's throughput
void debug_note_audio(size_t audio_bytes, size_t message_bytes);

/// @brief Notes one connection's SO_TIMESTAMPING setup, for the summary
void debug_note_timestamping(int flags, bool id_tcp, bool tx_swhw);

/// @brief Logs one `[tsync] exchange` line, accumulates a trace, prints the segment table to stderr
/// every SENDSPIN_DEBUG_TIME_EVERY replies (default 200; SENDSPIN_DEBUG_TIME_EACH=1 also prints
/// each one) and a `[tsync] summary` line every 10 s
void debug_time_reply_record(const TimeReplyTrace& trace);

}  // namespace sendspin::server
