// Copyright 2026 Sendspin Contributors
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

/// @file clock.h
/// @brief The server clock every timestamp is taken from

#pragma once

#include <cstdint>

namespace sendspin::server {

// TEMPORARY DEBUG (branch debug/time-sync-tai): on Linux the server clock is TAI, for measuring
// time sync against a TAI reference. Not for merging.

/// TEMPORARY DEBUG: the CLOCK_TAI reading, in seconds, that is server time 0 on Linux; a client
/// adds SERVER_EPOCH_TAI_S * 10^6 to a server time for CLOCK_TAI microseconds. Server times then
/// stay small enough for a double to hold them to well under a nanosecond.
constexpr int64_t SERVER_EPOCH_TAI_S = 1767225600;

/// TEMPORARY DEBUG: TAI - UTC since 2017-01-01, which the kernel must hold (chrony's
/// `leapsectz right/UTC`); check_server_clock() refuses any other
constexpr int64_t TAI_MINUS_UTC_S = 37;

/// @brief On Linux (TEMPORARY DEBUG): CLOCK_TAI less SERVER_EPOCH_TAI_S, rounded to the nearest
/// microsecond, so NTP-disciplined (slewed, and stepped if chrony steps). Elsewhere monotonic
/// microseconds at the clock's own rate: `mach_continuous_time` on macOS, the esp_timer's
/// `CLOCK_MONOTONIC` on ESP-IDF
int64_t now_us();

/// TEMPORARY DEBUG: a CLOCK_REALTIME instant in ns (a kernel software stamp) as a now_us() value:
/// exact on Linux (plus TAI_MINUS_UTC_S, less the epoch, rounded like now_us()), estimated by
/// sampling both clocks elsewhere
int64_t realtime_ns_to_now_us(int64_t realtime_ns);

/// TEMPORARY DEBUG: the kernel's clock state, read at startup and in each summary
struct ServerClockState {
    /// Linux only: CLOCK_TAI - CLOCK_REALTIME, in ns, as two reads bracket it
    int64_t tai_minus_realtime_ns{0};
    /// The two reads' spread, in ns
    int64_t read_spread_ns{0};
    /// adjtimex(): the kernel's TAI offset, s
    int tai_s{0};
    /// adjtimex(): STA_UNSYNC clear
    bool synced{false};
    /// adjtimex(): estimated and maximum error, us, and the current offset being slewed out, ns
    long est_error_us{0};
    long max_error_us{0};
    long offset_ns{0};
};

/// TEMPORARY DEBUG: reads the kernel's clock state (all zero off Linux)
ServerClockState read_server_clock();

/// TEMPORARY DEBUG: whether the clock is TAI as this build needs: on Linux, CLOCK_TAI -
/// CLOCK_REALTIME rounds to TAI_MINUS_UTC_S; always true elsewhere. Logs the clock and the stamp
/// conversion as `[tsync] clock ...` lines to stderr either way.
bool check_server_clock();

}  // namespace sendspin::server
