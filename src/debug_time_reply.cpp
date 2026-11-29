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

// TEMPORARY DEBUG (branches debug/time-reply-latency, debug/time-sync-tai). Not for merging.

#include "debug_time_reply.h"

#include "clock.h"
#include <time.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <climits>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <vector>

namespace sendspin::server {

namespace {

constexpr size_t SEGMENTS = 16;
constexpr std::array<const char*, SEGMENTS> NAMES = {
    "stamp->built     (json)",
    "built->encrypted (noise)",
    "encrypted->batched (copy)",
    "batched->posted  (on_writable rest)",
    "posted->net_start (thread hop)",
    "net_start->issue (frames ahead)",
    "issue->issued    (send syscall)",
    "issued->done     (completion)",
    "TOTAL stamp->issued",
    "d: stamp->sched  (kernel qdisc)",
    "d: stamp->sw tx  (driver)",
    "d: stamp->hw tx  (NIC)",
    "r: rx sw->app rx (kernel->net thread)",
    "r: rx hw->app rx (NIC->net thread)",
    "offset err (r-d)/2, sw, x10",
    "offset err (r-d)/2, hw, x10",
};
constexpr int64_t NONE = INT64_MIN;

struct Stats {
    std::mutex mutex;
    std::array<std::vector<int64_t>, SEGMENTS> samples;
    size_t count{0};
    size_t with_ahead{0};
    size_t rx_buffered{0};
    size_t key_mismatch{0};
    int max_unsent{-1};
    // The [tsync] summary's window
    int64_t window_start_us{0};
    size_t exchanges{0};
    size_t asked{0};
    size_t carried{0};
    std::array<size_t, 5> tx_kinds{};  // by TxStampKind
    std::array<size_t, 5> prev_kinds{};
    size_t t2_sw{0};
    size_t t2_app{0};
};

std::atomic<uint64_t> g_audio_bytes{0};
std::atomic<uint64_t> g_audio_messages{0};
std::atomic<uint64_t> g_audio_wire_bytes{0};
std::atomic<int> g_ts_flags{-1};
std::atomic<int> g_id_tcp{-1};
std::atomic<int> g_tx_swhw{-1};

constexpr int64_t SUMMARY_US = 10000000;

Stats& stats() {
    static Stats s;
    return s;
}

size_t env_size(const char* name, size_t fallback) {
    const char* v = std::getenv(name);
    return v != nullptr ? static_cast<size_t>(std::strtoul(v, nullptr, 10)) : fallback;
}

int64_t pct(std::vector<int64_t> v, double p) {
    std::sort(v.begin(), v.end());
    return v[std::min(v.size() - 1, static_cast<size_t>(p * static_cast<double>(v.size())))];
}

int64_t since(int64_t from, int64_t to) {
    return (from != 0 && to != 0) ? to - from : NONE;
}

}  // namespace

const char* to_string(TxStampKind kind) {
    switch (kind) {
        case TxStampKind::HW:
            return "hw";
        case TxStampKind::SW:
            return "sw";
        case TxStampKind::SCHED:
            return "sched";
        case TxStampKind::APP:
            return "app";
        case TxStampKind::NONE:
            break;
    }
    return "none";
}

BestTx debug_best_tx(const TimeReplyTrace& t) {
    static const bool protocol_hw = env_size("SENDSPIN_DEBUG_PROTOCOL_HW", 0) != 0;
    if (protocol_hw && t.hw_tx_us != 0) {
        return {t.hw_tx_us, TxStampKind::HW};
    }
    if (t.sw_tx_us != 0) {
        return {t.sw_tx_us, TxStampKind::SW};
    }
    if (t.sched_us != 0) {
        return {t.sched_us, TxStampKind::SCHED};
    }
    return {t.issued_us, TxStampKind::APP};
}

void debug_note_audio(size_t audio_bytes, size_t message_bytes) {
    g_audio_bytes.fetch_add(audio_bytes, std::memory_order_relaxed);
    g_audio_messages.fetch_add(1, std::memory_order_relaxed);
    g_audio_wire_bytes.fetch_add(message_bytes, std::memory_order_relaxed);
}

void debug_note_timestamping(int flags, bool id_tcp, bool tx_swhw) {
    g_ts_flags.store(flags);
    g_id_tcp.store(id_tcp ? 1 : 0);
    g_tx_swhw.store(tx_swhw ? 1 : 0);
}

namespace {

/// "-" for an absent stamp (0), else the value
struct Field {
    char text[24];
};

Field field(int64_t v, bool present) {
    Field f{};
    if (present) {
        std::snprintf(f.text, sizeof(f.text), "%lld", static_cast<long long>(v));
    } else {
        std::snprintf(f.text, sizeof(f.text), "-");
    }
    return f;
}

void log_exchange(const TimeReplyTrace& t, const BestTx& tx, bool t2_sw) {
    std::fprintf(
        stderr,
        "[tsync] exchange req=%lld t2=%lld t2_kind=%s t3_reply=%lld asked_il=%d il=%d "
        "prev_req=%s prev_t3=%s prev_kind=%s tx=%lld tx_kind=%s send=%lld tx_minus_send=%lld "
        "stamp_to_send=%lld sched=%s sw=%s hw=%s rx_app=%s frames_ahead=%zu rx_buffered=%d "
        "key_mismatch=%d\n",
        static_cast<long long>(t.client_transmitted), static_cast<long long>(t.request_rx_us),
        t2_sw ? "sw" : "app", static_cast<long long>(t.stamp_us), t.asked_interleaved ? 1 : 0,
        t.carried_previous ? 1 : 0, field(t.prev_client_transmitted, t.carried_previous).text,
        field(t.prev_server_transmitted, t.carried_previous).text,
        t.carried_previous ? to_string(t.prev_kind) : "-", static_cast<long long>(tx.us),
        to_string(tx.kind), static_cast<long long>(t.issued_us),
        static_cast<long long>(tx.us - t.issued_us),
        static_cast<long long>(t.issued_us - t.stamp_us), field(t.sched_us, t.sched_us != 0).text,
        field(t.sw_tx_us, t.sw_tx_us != 0).text, field(t.hw_tx_us, t.hw_tx_us != 0).text,
        field(t.rx_app_us, t.rx_app_us != 0).text, t.frame_index, t.rx_buffered ? 1 : 0,
        t.key_mismatch ? 1 : 0);
}

void log_summary(Stats& s, int64_t now) {
    const double seconds = static_cast<double>(now - s.window_start_us) / 1e6;
    const uint64_t audio = g_audio_bytes.exchange(0, std::memory_order_relaxed);
    const uint64_t messages = g_audio_messages.exchange(0, std::memory_order_relaxed);
    const uint64_t wire = g_audio_wire_bytes.exchange(0, std::memory_order_relaxed);
    const ServerClockState clock = read_server_clock();
    const auto share = [&](size_t n) {
        return s.exchanges == 0 ? 0.0 : static_cast<double>(n) / static_cast<double>(s.exchanges);
    };
    std::fprintf(
        stderr,
        "[tsync] summary window_s=%.3f exchanges=%zu exchanges_per_s=%.2f asked_il_share=%.3f "
        "il_share=%.3f tx_sw=%zu tx_sched=%zu tx_app=%zu tx_hw=%zu prev_sw=%zu prev_sched=%zu "
        "prev_app=%zu prev_hw=%zu t2_sw=%zu t2_app=%zu audio_chunks_per_s=%.1f "
        "audio_bytes_per_s=%.0f audio_wire_bytes_per_s=%.0f ts_flags=0x%x opt_id_tcp=%d "
        "opt_tx_swhw=%d tai_minus_realtime_ns=%lld clock_synced=%d est_error_us=%ld "
        "clock_offset_ns=%ld\n",
        seconds, s.exchanges, static_cast<double>(s.exchanges) / seconds, share(s.asked),
        share(s.carried), s.tx_kinds[static_cast<size_t>(TxStampKind::SW)],
        s.tx_kinds[static_cast<size_t>(TxStampKind::SCHED)],
        s.tx_kinds[static_cast<size_t>(TxStampKind::APP)],
        s.tx_kinds[static_cast<size_t>(TxStampKind::HW)],
        s.prev_kinds[static_cast<size_t>(TxStampKind::SW)],
        s.prev_kinds[static_cast<size_t>(TxStampKind::SCHED)],
        s.prev_kinds[static_cast<size_t>(TxStampKind::APP)],
        s.prev_kinds[static_cast<size_t>(TxStampKind::HW)], s.t2_sw, s.t2_app,
        static_cast<double>(messages) / seconds, static_cast<double>(audio) / seconds,
        static_cast<double>(wire) / seconds, static_cast<unsigned>(g_ts_flags.load()),
        g_id_tcp.load(), g_tx_swhw.load(), static_cast<long long>(clock.tai_minus_realtime_ns),
        clock.synced ? 1 : 0, clock.est_error_us, clock.offset_ns);
    s.window_start_us = now;
    s.exchanges = s.asked = s.carried = s.t2_sw = s.t2_app = 0;
    s.tx_kinds = {};
    s.prev_kinds = {};
}

}  // namespace

void debug_time_reply_record(const TimeReplyTrace& t) {
    const int64_t d_sw = since(t.stamp_us, t.sw_tx_us);
    const int64_t d_hw = since(t.stamp_us, t.hw_tx_us);
    const int64_t r_sw = since(t.rx_sw_us, t.rx_app_us);
    const int64_t r_hw = since(t.rx_hw_us, t.rx_app_us);
    const std::array<int64_t, SEGMENTS> d = {
        t.built_us - t.stamp_us,
        t.encrypted_us - t.built_us,
        t.batched_us - t.encrypted_us,
        t.posted_us - t.batched_us,
        t.net_start_us - t.posted_us,
        t.issue_us - t.net_start_us,
        t.issued_us - t.issue_us,
        t.done_us - t.issued_us,
        t.issued_us - t.stamp_us,
        since(t.stamp_us, t.sched_us),
        d_sw,
        d_hw,
        r_sw,
        r_hw,
        (d_sw != NONE && r_sw != NONE) ? (r_sw - d_sw) * 5 : NONE,
        (d_hw != NONE && r_hw != NONE) ? (r_hw - d_hw) * 5 : NONE,
    };
    static const size_t every = env_size("SENDSPIN_DEBUG_TIME_EVERY", 200);
    static const bool each = env_size("SENDSPIN_DEBUG_TIME_EACH", 0) != 0;
    Stats& s = stats();
    std::lock_guard lock(s.mutex);
    const BestTx tx = debug_best_tx(t);
    const bool t2_sw = t.rx_sw_us != 0 && t.request_rx_us == t.rx_sw_us;
    log_exchange(t, tx, t2_sw);
    const int64_t now = now_us();
    if (s.window_start_us == 0) {
        s.window_start_us = now;
    }
    ++s.exchanges;
    s.asked += t.asked_interleaved ? 1 : 0;
    s.carried += t.carried_previous ? 1 : 0;
    ++s.tx_kinds[static_cast<size_t>(tx.kind)];
    if (t.carried_previous) {
        ++s.prev_kinds[static_cast<size_t>(t.prev_kind)];
    }
    (t2_sw ? s.t2_sw : s.t2_app) += 1;
    if (now - s.window_start_us >= SUMMARY_US) {
        log_summary(s, now);
    }
    if (each) {
        std::fprintf(stderr, "[time-reply]");
        for (size_t i = 0; i < SEGMENTS; ++i) {
            if (d[i] != NONE) {
                std::fprintf(stderr, " s%zu=%lld", i, (long long)d[i]);
            }
        }
        std::fprintf(stderr, " frames_ahead=%zu rx_buffered=%d key_mismatch=%d\n", t.frame_index,
                     t.rx_buffered ? 1 : 0, t.key_mismatch ? 1 : 0);
    }
    for (size_t i = 0; i < SEGMENTS; ++i) {
        if (d[i] != NONE) {
            s.samples[i].push_back(d[i]);
        }
    }
    ++s.count;
    s.with_ahead += t.frame_index > 0 ? 1 : 0;
    s.rx_buffered += t.rx_buffered ? 1 : 0;
    s.key_mismatch += t.key_mismatch ? 1 : 0;
    s.max_unsent = std::max(s.max_unsent, t.unsent_bytes);
    if (s.count < every) {
        return;
    }
    std::fprintf(stderr,
                 "[time-reply] %zu replies, %zu behind other frames, %zu requests buffered, %zu "
                 "key mismatches, max unsent %d B (us; offset err in 0.1 us)\n",
                 s.count, s.with_ahead, s.rx_buffered, s.key_mismatch, s.max_unsent);
    std::fprintf(stderr, "  %-38s %6s %7s %7s %7s %7s %7s\n", "segment", "n", "min", "p50", "p90",
                 "p99", "max");
    for (size_t i = 0; i < SEGMENTS; ++i) {
        const auto& v = s.samples[i];
        if (v.empty()) {
            std::fprintf(stderr, "  %-38s %6s\n", NAMES[i], "-");
            continue;
        }
        std::fprintf(stderr, "  %-38s %6zu %7lld %7lld %7lld %7lld %7lld\n", NAMES[i], v.size(),
                     (long long)pct(v, 0.0), (long long)pct(v, 0.5), (long long)pct(v, 0.9),
                     (long long)pct(v, 0.99), (long long)*std::max_element(v.begin(), v.end()));
        s.samples[i].clear();
    }
    s.count = s.with_ahead = s.rx_buffered = s.key_mismatch = 0;
    s.max_unsent = -1;
}

}  // namespace sendspin::server
