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

/// @file test_sched_admission.cpp
/// @brief Write admission and readiness

#include "sched/admission.h"
#include "sched/constants.h"
#include <gtest/gtest.h>

#include <cstdint>
#include <optional>

namespace {

using sendspin::server::sched::AdmissionInput;
using sendspin::server::sched::Anchor;
using sendspin::server::sched::InputKind;
using sendspin::server::sched::InputState;
using sendspin::server::sched::NEVER;
using sendspin::server::sched::RunState;
using sendspin::server::sched::WriteDecision;
namespace sched = sendspin::server::sched;

constexpr int64_t MS = 1000;
constexpr uint64_t RING = 100000000;
constexpr uint64_t R_MIN = 882;

/// A buffered input: 44.1 kHz, G 560 ms, W 1 s
AdmissionInput buffered(RunState run, uint64_t head) {
    AdmissionInput in;
    in.run = run;
    in.head = head;
    in.head_rate = 44100;
    in.group_lead_us = 560 * MS;
    in.write_ahead_us = 1000 * MS;
    in.ring_limit = RING;
    return in;
}

/// A live input: 48 kHz, G 140 ms, W_live 200 ms, L_p 30 ms, J_in 10 ms; k* is the cell after the
/// head's, 50 at 1140 ms, when the head is a second in
AdmissionInput live(RunState run, uint64_t head) {
    AdmissionInput in;
    in.kind = InputKind::LIVE;
    in.run = run;
    in.head = head;
    in.head_rate = 48000;
    in.group_lead_us = 140 * MS;
    in.write_ahead_us = 200 * MS;
    in.ring_limit = RING;
    in.shift_index = 50;
    in.rebase.kind = InputKind::LIVE;
    in.rebase.group_lead_us = 140 * MS;
    in.rebase.pipeline_latency_us = 30 * MS;
    in.rebase.live_jitter_us = 10 * MS;
    return in;
}

/// The live input's epoch 1: T0 140 ms from position 0
Anchor epoch_j() {
    return sched::make_anchor(140 * MS, 0, 48000, 2);
}

/// Epoch 2: T0 2610 ms from position 0
Anchor epoch2() {
    return sched::make_anchor(2610 * MS, 0, 44100, 2);
}

/// Epoch 3: resumed at 12000 from 281,799, T0 12560
Anchor epoch3() {
    return sched::make_anchor(12560 * MS, 281799, 44100, 2);
}

TEST(SchedAdmission, AdmissionLimit) {
    AdmissionInput paused = buffered(RunState::PAUSED, 350595);
    paused.p_pause = 281799;
    AdmissionInput live_paused = paused;
    live_paused.kind = InputKind::LIVE;
    live_paused.ring_limit = 400000;
    AdmissionInput draining = buffered(RunState::PLAYING, 100000);
    draining.draining = true;
    AdmissionInput latched = buffered(RunState::NONE, 0);
    latched.latched = true;
    AdmissionInput small_ring = buffered(RunState::PLAYING, 100000);
    small_ring.ring_limit = 150000;
    AdmissionInput live_draining_pause = live_paused;
    live_draining_pause.draining = true;
    // k* is the cell holding the head, 113, at 4870 ms; G 560 ms, od_max 0
    AdmissionInput stalled = buffered(RunState::PLAYING, 100000);
    stalled.shift_index = 113;
    stalled.rebase.group_lead_us = 560 * MS;
    AdmissionInput on_time = stalled;
    on_time.shift_index = 140;
    AdmissionInput buffered_j = live(RunState::PLAYING, 48000);
    buffered_j.kind = InputKind::BUFFERED;
    buffered_j.rebase.kind = InputKind::BUFFERED;
    const auto shifted_j = [] {
        Anchor anchor = epoch_j();
        sched::add_shift(anchor, 50, 80 * MS);
        return anchor;
    };

    struct Row {
        const char* name;
        AdmissionInput in;
        Anchor anchor;
        int64_t now;
        uint64_t limit;
    };
    const Row rows[] = {
        {"Control: frozen while paused", paused, epoch2(), 10000 * MS, 325899},
        // The first write at 0 anchors and admits W of 44.1 kHz
        {"a write into a new run admits W", buffered(RunState::NONE, 0), epoch2(), 0, 44100},
        {"a write into a pending epoch admits W", buffered(RunState::PENDING, 0), epoch2(),
         2050 * MS, 44100},
        // P_max(5000) = 174,195
        {"playing: up to now + G + W", buffered(RunState::PLAYING, 100000), epoch2(), 5000 * MS,
         174195},
        // At 12560 the limit reaches the head
        {"playing at the head", buffered(RunState::PLAYING, 350595), epoch3(), 12560 * MS, 350595},
        // Admission reaches P_end at 20070.300
        {"reaches P_end", buffered(RunState::PLAYING, 600000), epoch3(), 20070300, 681799},
        {"a head ahead of the horizon admits nothing", buffered(RunState::PLAYING, 350595),
         epoch3(), 12000 * MS, 350595},
        {"the ring caps it", small_ring, epoch2(), 5000 * MS, 150000},
        {"draining refuses", draining, epoch2(), 5000 * MS, 100000},
        {"latched refuses", latched, epoch2(), 0, 0},
        {"live paused takes up to the ring", live_paused, epoch2(), 10000 * MS, 400000},
        {"a live pause during a drain refuses", live_draining_pause, epoch2(), 10000 * MS, 350595},
        // At 6000 ms frame 113 is 1130 ms late, so the head's time counts the 1690 ms shift that
        // restores G: 100,000 + floor(992,427 us at 44.1 kHz)
        {"a stalled input admits as if rebased", stalled, epoch2(), 6000 * MS, 143766},
        {"a k* on time changes nothing", on_time, epoch2(), 5000 * MS, 174195},
        // Live: H = t + 140 + 200 ms; the head's time is 1140 ms
        {"live: up to now + G + W_live", live(RunState::PLAYING, 48000), epoch_j(), 1000 * MS,
         57600},
        // The live threshold is G - L_p - M_pump = 100 ms of lead for k*
        {"live: k* at the threshold admits the plain horizon", live(RunState::PLAYING, 48000),
         epoch_j(), 1040 * MS, 59520},
        // Once rebased the head is G - L_p + J_in = 120 ms ahead, so 220 ms fit past it
        {"live: k* under the threshold admits as if rebased", live(RunState::PLAYING, 48000),
         epoch_j(), 1040001, 58560},
        {"live: a stalled head admits what rebase_delta implies", live(RunState::PLAYING, 48000),
         epoch_j(), 1100 * MS, 58560},
        {"live: the same once the 80 ms shift is applied", live(RunState::PLAYING, 48000),
         shifted_j(), 1100 * MS, 58560},
        {"buffered at the same lead does not rebase", buffered_j, epoch_j(), 1100 * MS, 62400},
    };
    for (const Row& row : rows) {
        SCOPED_TRACE(row.name);
        EXPECT_EQ(sched::admission_limit(row.in, row.anchor, row.now), row.limit);
    }
}

TEST(SchedAdmission, DecideWrite) {
    AdmissionInput paused = buffered(RunState::PAUSED, 350595);
    paused.p_pause = 281799;
    AdmissionInput draining = buffered(RunState::PLAYING, 100000);
    draining.draining = true;
    AdmissionInput latched = buffered(RunState::NONE, 0);
    latched.latched = true;
    AdmissionInput both = draining;
    both.latched = true;

    struct Taken {
        uint64_t frames;
        InputState state;
    };
    struct Row {
        const char* name;
        AdmissionInput in;
        uint64_t offered;
        Taken decision;
    };
    const Row rows[] = {
        {"Control: room for everything", buffered(RunState::NONE, 0), 882, {882, InputState::OPEN}},
        {"cut short by admission", buffered(RunState::NONE, 0), 441000, {44100, InputState::FULL}},
        // Writes during the pause take nothing
        {"frozen while paused", paused, 882, {0, InputState::FULL}},
        {"draining", draining, 882, {0, InputState::DRAINING}},
        {"latched", latched, 882, {0, InputState::STOP_LATCHED}},
        {"the latch reports first", both, 882, {0, InputState::STOP_LATCHED}},
        // A live input's first write admits W_live
        {"a live run's first write admits W_live",
         live(RunState::NONE, 0),
         48000,
         {9600, InputState::FULL}},
        // The head's time, which a live write's lowering reads, comes with a playing epoch's
        {"playing", buffered(RunState::PLAYING, 0), 0, {0, InputState::OPEN}},
    };
    for (const Row& row : rows) {
        SCOPED_TRACE(row.name);
        const WriteDecision decision = sched::decide_write(row.in, epoch2(), row.offered, 0);
        EXPECT_EQ(decision.frames, row.decision.frames);
        EXPECT_EQ(decision.state, row.decision.state);
        EXPECT_EQ(decision.head_us, row.in.run == RunState::PLAYING
                                        ? std::optional(sched::time_of(epoch2(), row.in.head))
                                        : std::nullopt);
    }
}

TEST(SchedAdmission, ReadinessTime) {
    // 44,100 admitted at 0 with T0 560; one cell more is admitted at 20 ms
    const Anchor epoch1 = sched::make_anchor(560 * MS, 0, 44100, 2);
    AdmissionInput paused = buffered(RunState::PAUSED, 350595);
    paused.p_pause = 281799;
    AdmissionInput draining = buffered(RunState::PLAYING, 44100);
    draining.draining = true;
    AdmissionInput stalled = buffered(RunState::PLAYING, 44100);
    stalled.shift_index = 0;
    stalled.rebase.group_lead_us = 560 * MS;
    AdmissionInput live_full = live(RunState::PLAYING, 57600);
    live_full.shift_index = 60;
    const AdmissionInput live_stalled = live(RunState::PLAYING, 58560);

    struct Row {
        const char* name;
        AdmissionInput in;
        Anchor anchor;
        int64_t now;
        int64_t ready;
    };
    const Row rows[] = {
        {"Control: the next cell", buffered(RunState::PLAYING, 44100), epoch1, 0, 20 * MS},
        {"already admitted", buffered(RunState::PLAYING, 44100), epoch1, 20 * MS, 20 * MS},
        // After the resume the host can write again from 12580
        {"after the resume", buffered(RunState::PLAYING, 350595), epoch3(), 12000100, 12580 * MS},
        {"a new run is ready at once", buffered(RunState::NONE, 0), epoch1, 5 * MS, 5 * MS},
        {"paused buffered waits for an event", paused, epoch2(), 9000 * MS, NEVER},
        {"draining", draining, epoch1, 0, NEVER},
        // Frame 0 is 1440 ms late at 2000 ms, and the shift that restores G puts the head at the
        // horizon: only the next publish or shift moves admission
        {"a pending rebase waits for an event", stalled, epoch1, 2000 * MS, NEVER},
        // The head at 1340 ms is at the horizon; 882 samples more at 48 kHz take 18,375 us
        {"live: the inverse of P_max", live_full, epoch_j(), 1000 * MS, 1018375},
        {"live: a stalled head waits for an event", live_stalled, epoch_j(), 1100 * MS, NEVER},
    };
    for (const Row& row : rows) {
        SCOPED_TRACE(row.name);
        const int64_t ready = sched::readiness_time(row.in, row.anchor, R_MIN, row.now);
        EXPECT_EQ(ready, row.ready);
        if (ready != NEVER && ready > row.now) {
            // The limit admits r_min exactly from that instant, not a microsecond earlier
            EXPECT_GE(sched::admitted_past_head(row.in, row.anchor, ready), R_MIN);
            EXPECT_LT(sched::admitted_past_head(row.in, row.anchor, ready - 1), R_MIN);
        }
    }
}

// Admission across a flush and a pause: positions restart at p0 = 0, a pause after the flush
// freezes at p0 + W, and a pending epoch admits W from p0 however much was written before
TEST(SchedAdmission, FlushAndPauseAdmitWFromP0) {
    constexpr uint64_t w_samples = 44100;
    AdmissionInput paused = buffered(RunState::PAUSED, 0);
    paused.p_pause = 0;
    AdmissionInput paused_written = paused;
    paused_written.head = 30000;
    AdmissionInput pending_written = buffered(RunState::PENDING, 30000);
    struct Row {
        const char* name;
        AdmissionInput in;
        uint64_t limit;
    };
    const Row rows[] = {
        {"Control: pending, nothing written", buffered(RunState::PENDING, 0), w_samples},
        {"paused after a flush, nothing written", paused, w_samples},
        {"paused after a flush, some written", paused_written, w_samples},
        {"pending with input staged admits W from p0, not from the head", pending_written,
         w_samples},
    };
    for (const Row& row : rows) {
        SCOPED_TRACE(row.name);
        EXPECT_EQ(sched::admission_limit(row.in, epoch2(), 50000 * MS), row.limit);
    }
}

// A player asking for 3 s puts the group lead past the staging ring's lead allowance: with the
// full W, `G + W` passes the ring, which then bounds the input and frees only as core releases
// what played, while the input waits for nothing to write. `G + W` is cut to the staging room, so
// the horizon bounds it and readiness keeps a time.
TEST(SchedAdmission, LeadPastTheStagingAllowanceCutsW) {
    // 48 kHz, G 3010 ms, W 10 s, a 12 s ring; T0 3010 from position 0. At 4 s core has released
    // the ring up to the playhead, 47,520
    const Anchor anchor = sched::make_anchor(3010 * MS, 0, 48000, 2);
    AdmissionInput in = buffered(RunState::PLAYING, 0);
    in.head_rate = 48000;
    in.group_lead_us = 3010 * MS;
    in.write_ahead_us = 10000 * MS;
    in.ring_limit = 576000;
    AdmissionInput full = in;
    full.head = 576000;
    AdmissionInput cut = in;
    cut.staging_room_us = 11750 * MS;
    AdmissionInput cut_new_run = cut;
    cut_new_run.run = RunState::NONE;
    AdmissionInput released = cut;
    released.retain_from = 47520;
    released.ring_limit = 47520 + 576000;
    AdmissionInput at_horizon = released;
    at_horizon.head = 611520;

    // Control: with the full W the ring caps the input before the run starts, and readiness waits
    // for an event that no write prompts
    EXPECT_EQ(sched::admission_limit(in, anchor, 2000 * MS), 576000U);
    EXPECT_EQ(sched::readiness_time(full, anchor, R_MIN, 2000 * MS), NEVER);
    // The first write admits W from p0, and before the run starts the room from p0, 11,750 ms
    EXPECT_EQ(sched::admission_limit(cut_new_run, anchor, 0), 480000U);
    EXPECT_EQ(sched::admission_limit(cut, anchor, 2000 * MS), 564000U);
    // Playing, the room from now: 15,750 ms, 12,740 ms of input, within the ring
    EXPECT_EQ(sched::admission_limit(released, anchor, 4000 * MS), 611520U);
    // At the horizon, the next 882 samples (18,375 us at 48 kHz) are admitted that much later
    EXPECT_EQ(sched::readiness_time(at_horizon, anchor, R_MIN, 4000 * MS), 4018375);
    EXPECT_LT(sched::admitted_past_head(at_horizon, anchor, 4018374), R_MIN);
    EXPECT_GE(sched::admitted_past_head(at_horizon, anchor, 4018375), R_MIN);
    // A room under the lead: the players get the room's lead, and the input still plays
    AdmissionInput short_room = cut;
    short_room.staging_room_us = 2750 * MS;
    AdmissionInput short_new_run = short_room;
    short_new_run.run = RunState::NONE;
    EXPECT_EQ(sched::admission_limit(short_new_run, anchor, 0), 132000U);
    short_room.head = 132000;
    EXPECT_EQ(sched::readiness_time(short_room, anchor, R_MIN, 2000 * MS), 3028375);
    short_room.retain_from = 47520;
    short_room.ring_limit = 47520 + 576000;
    EXPECT_EQ(sched::admission_limit(short_room, anchor, 4000 * MS), 179520U);
}

}  // namespace
