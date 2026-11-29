# TAI time-sync test build (temporary debug branch)

Branch: `debug/time-sync-tai`, from `debug/time-reply-latency` rebased onto main. Not for merging,
no PR. The client side is sendspin-cpp's `debug/time-interleaved`.

This build measures Sendspin time-sync accuracy against an external TAI ground truth:

- On Linux the server clock is the machine's NTP-disciplined CLOCK_TAI.
- Every `server/time` exchange is logged as one key=value line.
- One player gets continuous audio while time sync runs.

## Clock requirement

- **Clock:** on Linux, `now_us()` (`src/clock.cpp`) is CLOCK_TAI less a fixed epoch, rounded to
  the nearest microsecond. Every server time comes from it: `server/time`, the chunks' playback
  timestamps, `send_ahead`, scheduling, the deadlines, the timers.
- **Epoch:** `SERVER_EPOCH_TAI_S = 1767225600` (`src/clock.h`): server time 0 is the CLOCK_TAI
  reading 1767225600 s, which is 2025-12-31T23:59:23 UTC.
  - For CLOCK_TAI microseconds, a client adds `1767225600000000` to any server time.
  - With the epoch, server times stay about 3e13 us instead of 1.8e15. The client's time filter
    (sendspin-cpp `time_filter.h`) keeps its offset in a `double`, whose ulp at 1.8e15 is 0.25 us.
  - The startup line prints the epoch (`epoch_tai_us`).
- **chrony:** the kernel's TAI offset must be set. In chrony.conf:

  ```text
  leapsectz right/UTC
  ```

  Restart chronyd, then check that `adjtimex --print` (package `adjtimex`) or `chronyc tracking`
  reports `tai: 37`.
- **Startup check:** before anything else, server_cli reads CLOCK_REALTIME, CLOCK_TAI and
  CLOCK_REALTIME again. If CLOCK_TAI minus the midpoint does not round to 37 s, it prints
  `[tsync] FATAL: ...` and exits 1.
  - An unsynchronized clock (`STA_UNSYNC`) prints a warning but runs.
  - Start the server only once `chronyc tracking` shows it synced: a chrony step (`makestep`)
    while running moves every server time and fires deadlines early or late.
- **Kernel stamps:** SO_TIMESTAMPING software stamps are CLOCK_REALTIME. They convert as
  `server_us = round((realtime_ns + 37 s - epoch) / 1000)`, exact, with no estimate. This is the
  same kernel timekeeper and the same whole-second offset, rounded as `now_us()` rounds.
  - The second `[tsync] clock` line logs the conversion. Its `residual_ns` is only the jitter of
    reading the two clocks.
- **Rounding:** server times and stamps round to the nearest microsecond. That is uniform error
  of +-0.5 us per value, with no bias.
- **macOS:** no CLOCK_TAI. `now_us()` stays `mach_continuous_time` and nothing is TAI, so the
  numbers from a macOS build are not usable for this test.

## Building and running

On the Linux box disciplined by chrony from the GPS server (192.168.1.63):

```bash
git -C sendspin-server-cpp switch debug/time-sync-tai
cmake -S sendspin-server-cpp -B build-tai -DCMAKE_BUILD_TYPE=RelWithDebInfo -DSENDSPIN_SERVER_ENABLE_WERROR=ON
cmake --build build-tai -j --target server_cli
build-tai/examples/server_cli/server_cli --time-test --log-level info /tmp/ss-state 2>&1 | tee tsync.log
```

- **What `--time-test` sets:**
  - `--approve-all`, `--one-group` and `--loop`.
  - It writes a 30 s tone to `/tmp/sendspin-time-test-tone.wav`: 48 kHz, 16-bit stereo, 440 Hz
    left and 660 Hz right at about -12 dBFS.
  - As soon as a player connects, it plays that tone, looped, as a buffered input to the server's
    group. That is the normal playback lead and buffering; the codec is the one the player picks.
- **One client only:** keep exactly one client. `--only <name prefix>` limits the clients dialed
  from mDNS, `--no-browse` dials none (for a client that connects in), and `--connect ws://...`
  dials one.
- **Logs:** they go to stderr. `grep '^\[tsync\]'` keeps this test's lines. `SENDSPIN_DEBUG_TIME_EVERY`
  still prints the older segment table (`[time-reply]`).
- **The client:** sendspin-cpp `debug/time-interleaved` asks for interleaved replies (it defaults
  to them on that branch, or `SENDSPIN_TIME_INTERLEAVED=1`).

## Interleaved mode

- **Request:** a `client/time` with `"interleaved": true`.
- **Reply:** the `server/time` adds `"previous": {"client_transmitted", "server_transmitted"}`, the
  previous reply's request id and its actual send time.
  - **T2** (`server_received`): the kernel software receive stamp of the read that brought the
    `client/time`. It is the network thread's stamp only when that read had none, see `t2_kind`.
  - **T3** (`previous.server_transmitted`): the kernel software transmit stamp (SCM_TSTAMP_SND) of
    the previous reply's last byte.
    - If no software stamp arrives within one 500 us poll, it is the scheduler stamp
      (SCM_TSTAMP_SCHED).
    - If neither arrives within 10 ms, it is the application's clock when `send()` returned.
    - The exchange lines give the kind (`prev_kind`). Use only `sw` for accuracy.
  - The reply's own `server_transmitted` is still the application's stamp before encryption.
    `previous` goes only when the stamp reached the session before the next request is answered.
- **Matching:** send stamps reach their reply by key: OPT_ID counts bytes, from `write_seq` with
  OPT_ID_TCP and from `snd_una` minus SIOCOUTQ without. The key is the reply's last byte. Up to
  eight replies wait at once.
- **Fixed on the old branch (kept):**
  - NIC stamps went on the wire on the NIC's clock.
  - Stamps were lost when the options were cleared after each send.

  The options stay set for the socket's life. Only the generation bits are set around a reply's
  send.

## Log lines

Every line starts with `[tsync]` and a kind. Fields are `key=value`, `-` when absent. Times are
server microseconds: add `epoch_tai_us` for CLOCK_TAI. Durations are in microseconds.

### `[tsync] clock` (at startup)

| Field | Meaning |
| --- | --- |
| `source` | `CLOCK_TAI` on Linux |
| `epoch_tai_s`, `epoch_tai_us` | the epoch subtracted; add `epoch_tai_us` back |
| `tai_minus_realtime_ns` | CLOCK_TAI minus CLOCK_REALTIME as read, 37 s plus read jitter |
| `read_spread_ns` | the time the bracketing reads took |
| `adjtimex_tai_s` | the kernel's TAI offset (`tai` of adjtimex) |
| `synced` | 1 when `STA_UNSYNC` is clear |
| `est_error_us`, `max_error_us` | the kernel's estimated and maximum error, as chrony sets them |
| `offset_ns` | the offset the kernel is still slewing out |
| `kernel` | `uname -r` |
| `rounding` | `nearest_us` |
| `stamp_conversion`, `exact`, `residual_ns` | second line: how kernel stamps convert |

### `[tsync] timestamping` (each connection)

| Field | Meaning |
| --- | --- |
| `flags` | the SO_TIMESTAMPING flags set (`ok=0`: none took) |
| `opt_id_tcp` | 1 when the kernel took OPT_ID_TCP (Linux 6.2 and later) |
| `opt_tx_swhw` | 1 when it took OPT_TX_SWHW (software and hardware stamps both kept) |
| `key_base`, `outq` | the send-stamp key's base and the send queue then |

### `[tsync] audio` (startup and first player)

`source`, `path`, `rate`, `channels`, `bits`, `left_hz`, `right_hz`, `seconds`, `loop` and `input`
describe the tone. `start players=<n>` logs when it starts.

### `[tsync] exchange` (one per server/time, once its send stamps are in or 10 ms passed)

| Field | Meaning |
| --- | --- |
| `req` | the request's `client_transmitted`, its id |
| `t2` | `server_received` as sent |
| `t2_kind` | `sw` (kernel software receive stamp) or `app` (network thread's stamp, the read had none or the request was already buffered) |
| `t3_reply` | this reply's `server_transmitted` (application stamp before encryption) |
| `asked_il` | the request asked for interleaved mode |
| `il` | the reply carried `previous` |
| `prev_req`, `prev_t3`, `prev_kind` | what `previous` carried: the earlier `req`, its T3 and where that T3 came from |
| `tx` | this reply's own best send time, what the next interleaved reply reports as T3 |
| `tx_kind` | `sw`, `sched`, `app` (or `hw` with `SENDSPIN_DEBUG_PROTOCOL_HW=1`) |
| `send` | when the async write of this reply's frame returned from its initiation, its `send()` attempted (application clock) |
| `tx_minus_send` | `tx - send`: kernel stamp past the send call |
| `stamp_to_send` | `send - t3_reply`: the application stamp to the send call |
| `sched`, `sw`, `hw` | the raw scheduler, software and NIC send stamps, converted |
| `rx_app` | the network thread's stamp of the request's read |
| `frames_ahead` | frames (audio) written ahead of the reply in the same write |
| `rx_buffered` | the request came from Beast's buffer with no read of its own |
| `key_mismatch` | a stamp came back whose key matched no waiting reply |

For the exchange the client completes with a reply carrying `previous`, the four times are:

- T1: the client's own, `prev_req`.
- T2: `t2` of the line whose `req` is `prev_req`.
- T3: `prev_t3`.
- T4: the client's own.

### `[tsync] summary` (every 10 s, written with an exchange)

| Field | Meaning |
| --- | --- |
| `window_s`, `exchanges`, `exchanges_per_s` | the window and its exchanges |
| `asked_il_share`, `il_share` | share of requests asking for interleaved, of replies carrying `previous` |
| `tx_sw`, `tx_sched`, `tx_app`, `tx_hw` | the replies' own send stamp kinds |
| `prev_sw`, `prev_sched`, `prev_app`, `prev_hw` | the kinds of the T3s sent in `previous` |
| `t2_sw`, `t2_app` | the receive stamp kinds |
| `audio_chunks_per_s`, `audio_bytes_per_s`, `audio_wire_bytes_per_s` | audio chunks taken for sending, their encoded audio bytes and their whole messages |
| `ts_flags`, `opt_id_tcp`, `opt_tx_swhw` | the last connection's SO_TIMESTAMPING setup |
| `tai_minus_realtime_ns`, `clock_synced`, `est_error_us`, `clock_offset_ns` | the clock re-read: a change in TAI offset or a lost sync shows here |

## Older environment switches (still there)

| Variable | Effect |
| --- | --- |
| `SENDSPIN_DEBUG_TIME_EVERY=<n>` | replies per `[time-reply]` segment table (default 200) |
| `SENDSPIN_DEBUG_TIME_EACH=1` | one `[time-reply]` line per reply (`sN` = segment N) |
| `SENDSPIN_DEBUG_APP_RX=1` | keep the network thread's receive stamp as `server_received` |
| `SENDSPIN_DEBUG_WANT_HW=1` | wait up to 10 ms for a NIC send stamp even when receives have none |
| `SENDSPIN_DEBUG_HW_SYNCED=1` | take the NIC's clock as CLOCK_REALTIME (phc2sys runs) |
| `SENDSPIN_DEBUG_PROTOCOL_HW=1` | NIC stamps, converted, in `server_received` and `previous` (not TAI-exact; leave off) |
| `SENDSPIN_DEBUG_NO_ID_TCP=1` | skip OPT_ID_TCP, as a kernel before 6.2 does |

## What can still offset the server's TAI

- **chrony:** the box's error against the GPS server, about 1 us. `est_error_us` and
  `clock_offset_ns` in the summaries show what the kernel thinks of it.
- **Rounding:** +-0.5 us uniform on each of T2 and T3, no bias.
- **Software stamps:**
  - A receive stamp is taken when the driver hands the packet to the stack, after the NIC's DMA
    and interrupt latency.
  - A send stamp is taken when the driver takes the packet, before the NIC sends it.
  - Both are some microseconds off the wire and not symmetric, so the asymmetry is a constant-ish
    offset in the client's result. NIC stamps would remove it, but they are on the NIC's clock;
    see the old branch's notes for phc2sys.
- **Non-`sw` kinds:** `t2_kind=app` or a `prev_kind` other than `sw` carry the application's or
  the qdisc's delay. Filter them out.
