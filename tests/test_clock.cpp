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

/// @file test_clock.cpp
/// @brief now_us() counts microseconds: on Linux CLOCK_TAI less the debug epoch (TEMPORARY DEBUG,
/// branch debug/time-sync-tai), elsewhere the system's raw monotonic clock; and kernel software
/// stamps convert onto it exactly.

#include "clock.h"
#include <gtest/gtest.h>

#include <cstdint>
#include <ctime>

namespace {

using sendspin::server::now_us;
using sendspin::server::realtime_ns_to_now_us;
using sendspin::server::SERVER_EPOCH_TAI_S;
using sendspin::server::TAI_MINUS_UTC_S;

[[maybe_unused]] constexpr int64_t NS_PER_S = 1000000000;

// The clock now_us() reads, independently computed: on Linux CLOCK_TAI less the epoch, rounded to
// the nearest microsecond; on macOS CLOCK_MONOTONIC_RAW, which is mach_continuous_time
int64_t reference_us() {
    timespec ts{};
#if defined(__linux__)
    clock_gettime(CLOCK_TAI, &ts);
    return ((static_cast<int64_t>(ts.tv_sec) - SERVER_EPOCH_TAI_S) * 1000000) +
           ((ts.tv_nsec + 500) / 1000);
#else
    clock_gettime(CLOCK_MONOTONIC_RAW, &ts);
    return (static_cast<int64_t>(ts.tv_sec) * 1000000) + (ts.tv_nsec / 1000);
#endif
}

// Each read lies between reference reads taken just before and just after it, so scheduling
// cannot fail this, and reads never go back (with no clock step during the test). A timebase,
// unit, epoch or rate error shows as an offset of seconds or more rather than needing a sleep.
TEST(Clock, ReadsTheServerClockInMicroseconds) {
    // The same counter converted twice, each rounding, so they differ by a microsecond at most
    constexpr int64_t TOLERANCE_US = 2;
    constexpr int READS = 10000;
    int64_t previous = now_us();
    for (int i = 0; i < READS; ++i) {
        const int64_t before = reference_us();
        const int64_t now = now_us();
        const int64_t after = reference_us();
        ASSERT_GE(now, before - TOLERANCE_US) << "read " << i;
        ASSERT_LE(now, after + TOLERANCE_US) << "read " << i;
        ASSERT_GE(now, previous) << "read " << i;
        previous = now;
    }
}

#if defined(__linux__)

// The epoch keeps server times far below 2^53, where a double holds them to under a nanosecond:
// past the epoch, and within a century of it
TEST(Clock, ServerTimesStaySmallAfterTheEpoch) {
    constexpr int64_t CENTURY_US = int64_t{100} * 366 * 86400 * 1000000;
    const int64_t now = now_us();
    EXPECT_GT(now, 0);
    EXPECT_LT(now, CENTURY_US);
}

// A CLOCK_REALTIME stamp converts by the fixed whole-second offset, rounded half up like now_us()
TEST(Clock, ConvertsRealtimeStampsExactly) {
    const int64_t epoch_realtime_ns = (SERVER_EPOCH_TAI_S - TAI_MINUS_UTC_S) * NS_PER_S;
    EXPECT_EQ(realtime_ns_to_now_us(epoch_realtime_ns), 0);
    EXPECT_EQ(realtime_ns_to_now_us(epoch_realtime_ns + 499), 0);
    EXPECT_EQ(realtime_ns_to_now_us(epoch_realtime_ns + 500), 1);
    EXPECT_EQ(realtime_ns_to_now_us(epoch_realtime_ns + 1499), 1);
    EXPECT_EQ(realtime_ns_to_now_us(epoch_realtime_ns + (3 * NS_PER_S) + 2500), 3000003);
}

// On a kernel holding the TAI offset, a stamp taken now lands where now_us() reads; without it
// (no chrony leapsectz) the server_cli check refuses to start, and this has nothing to compare
TEST(Clock, RealtimeStampsLandOnTheServerClock) {
    timespec real{};
    timespec tai{};
    clock_gettime(CLOCK_REALTIME, &real);
    clock_gettime(CLOCK_TAI, &tai);
    if (tai.tv_sec - real.tv_sec < TAI_MINUS_UTC_S - 1 ||
        tai.tv_sec - real.tv_sec > TAI_MINUS_UTC_S + 1) {
        GTEST_SKIP() << "the kernel's TAI offset is not " << TAI_MINUS_UTC_S << " s";
    }
    constexpr int64_t TOLERANCE_US = 1;
    const int64_t before = now_us();
    clock_gettime(CLOCK_REALTIME, &real);
    const int64_t after = now_us();
    const int64_t stamp =
        realtime_ns_to_now_us((static_cast<int64_t>(real.tv_sec) * NS_PER_S) + real.tv_nsec);
    EXPECT_GE(stamp, before - TOLERANCE_US);
    EXPECT_LE(stamp, after + TOLERANCE_US);
}

#endif

}  // namespace
