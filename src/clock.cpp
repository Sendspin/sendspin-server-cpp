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

#include "clock.h"

#if defined(__APPLE__)
#include <mach/mach_time.h>
#else
#include <ctime>
#endif
#if defined(__linux__)
#include <sys/timex.h>
#include <sys/utsname.h>
#endif

#include <cstdio>
#include <ctime>

namespace sendspin::server {

namespace {

constexpr int64_t NS_PER_US = 1000;
[[maybe_unused]] constexpr int64_t US_PER_S = 1000000;
constexpr int64_t NS_PER_S = 1000000000;

[[maybe_unused]] int64_t timespec_ns(const timespec& ts) {
    return (static_cast<int64_t>(ts.tv_sec) * NS_PER_S) + ts.tv_nsec;
}

/// ns to us, rounded half up (ns is never negative here)
[[maybe_unused]] int64_t round_us(int64_t ns) {
    return (ns + (NS_PER_US / 2)) / NS_PER_US;
}

}  // namespace

#if defined(__APPLE__)

int64_t now_us() {
    static const mach_timebase_info_data_t TIMEBASE = [] {
        mach_timebase_info_data_t info{};
        mach_timebase_info(&info);
        return info;
    }();
    const uint64_t ticks = mach_continuous_time();
    // Split so that ticks * numer cannot overflow
    const uint64_t whole = ticks / TIMEBASE.denom;
    const uint64_t rest = ticks % TIMEBASE.denom;
    const uint64_t ns = (whole * TIMEBASE.numer) + (rest * TIMEBASE.numer / TIMEBASE.denom);
    return static_cast<int64_t>(ns) / NS_PER_US;
}

#elif defined(__linux__)

int64_t now_us() {
    timespec ts{};
    clock_gettime(CLOCK_TAI, &ts);
    // The seconds less the epoch first, so the ns never come near int64's range
    return ((static_cast<int64_t>(ts.tv_sec) - SERVER_EPOCH_TAI_S) * US_PER_S) +
           round_us(ts.tv_nsec);
}

#else

int64_t now_us() {
    timespec ts{};
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (static_cast<int64_t>(ts.tv_sec) * US_PER_S) + (ts.tv_nsec / NS_PER_US);
}

#endif

#if defined(__linux__)

int64_t realtime_ns_to_now_us(int64_t realtime_ns) {
    // CLOCK_TAI is CLOCK_REALTIME plus the kernel's whole-second TAI offset, which
    // check_server_clock() has found to be TAI_MINUS_UTC_S: no estimate, no jitter
    return round_us(realtime_ns + ((TAI_MINUS_UTC_S - SERVER_EPOCH_TAI_S) * NS_PER_S));
}

ServerClockState read_server_clock() {
    ServerClockState state;
    timespec before{};
    timespec tai{};
    timespec after{};
    clock_gettime(CLOCK_REALTIME, &before);
    clock_gettime(CLOCK_TAI, &tai);
    clock_gettime(CLOCK_REALTIME, &after);
    const int64_t real_mid = (timespec_ns(before) + timespec_ns(after)) / 2;
    state.tai_minus_realtime_ns = timespec_ns(tai) - real_mid;
    state.read_spread_ns = timespec_ns(after) - timespec_ns(before);
    timex tx{};
    tx.modes = 0;
    if (::adjtimex(&tx) >= 0) {
        state.tai_s = tx.tai;
        state.synced = (tx.status & STA_UNSYNC) == 0;
        state.est_error_us = tx.esterror;
        state.max_error_us = tx.maxerror;
        state.offset_ns = (tx.status & STA_NANO) != 0 ? tx.offset : tx.offset * NS_PER_US;
    }
    return state;
}

bool check_server_clock() {
    const ServerClockState state = read_server_clock();
    utsname uts{};
    ::uname(&uts);
    const int64_t offset_s = (state.tai_minus_realtime_ns + (NS_PER_S / 2)) / NS_PER_S;
    const int64_t residual_ns = state.tai_minus_realtime_ns - (offset_s * NS_PER_S);
    std::fprintf(stderr,
                 "[tsync] clock source=CLOCK_TAI epoch_tai_s=%lld epoch_tai_us=%lld "
                 "tai_minus_realtime_ns=%lld read_spread_ns=%lld adjtimex_tai_s=%d synced=%d "
                 "est_error_us=%ld max_error_us=%ld offset_ns=%ld kernel=%s rounding=nearest_us\n",
                 static_cast<long long>(SERVER_EPOCH_TAI_S),
                 static_cast<long long>(SERVER_EPOCH_TAI_S * US_PER_S),
                 static_cast<long long>(state.tai_minus_realtime_ns),
                 static_cast<long long>(state.read_spread_ns), state.tai_s, state.synced ? 1 : 0,
                 state.est_error_us, state.max_error_us, state.offset_ns, uts.release);
    if (offset_s != TAI_MINUS_UTC_S) {
        std::fprintf(
            stderr,
            "[tsync] FATAL: CLOCK_TAI - CLOCK_REALTIME is %lld s (%lld ns), not %lld s: "
            "the kernel's TAI offset is not set. Set `leapsectz right/UTC` in "
            "chrony.conf, restart chronyd and check `adjtimex --print` (tai: %lld). "
            "Refusing to run on the wrong timescale.\n",
            static_cast<long long>(offset_s), static_cast<long long>(state.tai_minus_realtime_ns),
            static_cast<long long>(TAI_MINUS_UTC_S), static_cast<long long>(TAI_MINUS_UTC_S));
        return false;
    }
    if (!state.synced) {
        std::fprintf(stderr,
                     "[tsync] WARNING: the kernel reports the clock unsynchronized (STA_UNSYNC); "
                     "check `chronyc tracking`\n");
    }
    std::fprintf(stderr,
                 "[tsync] clock stamp_conversion=realtime_plus_%llds exact=1 residual_ns=%lld "
                 "server_us=(CLOCK_TAI_ns-%lld*10^9)/1000 rounded; tai_us=server_us+%lld\n",
                 static_cast<long long>(TAI_MINUS_UTC_S), static_cast<long long>(residual_ns),
                 static_cast<long long>(SERVER_EPOCH_TAI_S),
                 static_cast<long long>(SERVER_EPOCH_TAI_S * US_PER_S));
    return true;
}

#else

int64_t realtime_ns_to_now_us(int64_t realtime_ns) {
    timespec real{};
    const int64_t before = now_us();
    clock_gettime(CLOCK_REALTIME, &real);
    const int64_t after = now_us();
    // realtime - now at one instant, the midpoint of the two now_us() reads
    const int64_t offset_ns = timespec_ns(real) - ((before + after) * (NS_PER_US / 2));
    return (realtime_ns - offset_ns) / NS_PER_US;
}

ServerClockState read_server_clock() {
    return {};
}

bool check_server_clock() {
    std::fprintf(stderr,
                 "[tsync] clock source=monotonic (not Linux: no CLOCK_TAI; time-sync numbers "
                 "from this build are not TAI)\n");
    return true;
}

#endif

}  // namespace sendspin::server
