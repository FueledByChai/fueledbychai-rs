# 0163 — Until a record admits QFEX order entry, its codec with no probe mode admits loopback origins alone, arms and decodes as the probe's codec does, and runs in sessions only through a factory a test defines, amending 0132 and 0143 and reading 0122 item 4

Status: accepted
Date: 2026-12-02

## Context

- **What FBC-aecm asks.** FBC-cnyh's record is to admit QFEX order entry on the production
  factory. No codec exists yet for a configuration with no probe mode:
  - `QfexExec::probe` refuses such a configuration;
  - the factory's `exec_codec` returns `None` for it (0143 item 2).

  FBC-aecm builds that codec ahead of admission and runs it against the conformance stub, so
  FBC-cnyh admits code that has already run. 0156 names it for FBC-xf9y as "the no-probe codec
  (FBC-aecm's)".
- **What the records say outside a probe mode.**
  - 0132's Order of work, which 0143 item 4 reads as "outside either probe mode", keeps three
    rules there:
    - FBC-blcw's refusal of the cancel-on-disconnect arm;
    - FBC-zeb0's `exec_codec` `None`;
    - FBC-zeb0's rule that a private state frame ends the epoch.
  - 0122 item 4: "A factory can construct the private plan and codec for offline synthetic
    proof, but no `ExecSession` can open it until a later decision establishes complete
    order/fill/resync truth, private conformance, human review and owner-authorized provider
    acceptance."
  - 0132 item 6 and 0143 item 2 let a session open QFEX's plan under a probe mode alone. A
    configuration with no probe mode stays `exec: None`.
- **Why the codec cannot be tested as those rules stand.**
  - A codec that refuses its arm and ends its epoch on the first private state frame never
    reaches an epoch it may place on. The session's place gate (0058) waits for the arm's answer
    and the resync, so no place, cancel or resync of it could be shown.
  - The named suite's order-entry checks (0083, 0085) and FBC-aecm's done line run the codec in
    an `ExecSession`. Read literally, 0122 item 4 forbids that before admission.
- **What "the probe's codec" is.** One `QfexExec` serves every mode. Under a probe mode it:
  - arms once per epoch, answered by its own echo (0132 item 1, 0147);
  - keeps its epoch open and decodes the private frames (0147 item 2);
  - resyncs (0132 item 5);
  - settles cancels and places (0132 item 8, 0162).

  Two fences on places belong to the probe alone: 0145's refusal of every place under
  `production_probe`, and 0148 item 4's minimum-size stage fence.
- **What a loopback origin reaches.** An IP loopback origin reaches the local host over a direct
  connector. Through a SOCKS5 proxy it reaches the proxy's host. The probe refuses loopback
  origins behind a proxy that is not direct (0132 item 6), but the codec sees no proxy.

## Decision

This amends 0132's Order of work, as 0143 item 4 reads it, and says how 0122 item 4 applies to
this codec. It holds until the record FBC-cnyh writes admits QFEX order entry. It supersedes
nothing.

1. **A codec with no probe mode.** `QfexExec::unprobed` builds QFEX's order-entry codec for a
   configuration that sets no `qfex.exec.mode`.
   - It admits a trade origin and a REST origin only when each is an IP loopback address
     (`127.0.0.0/8` or `[::1]`, never a host name), under its schemes, with an optional port and
     nothing else. Every other origin, either QFEX environment's included, is refused naming
     the key, never its value. It reads no market-data origin.
   - It reads 0122 item 1's account binding, and the probe modes' settings by 0132 item 6's
     rules: the page size, the resync's deadline, and each request's deadline, which must be
     longer than the 500 ms speed bump.
   - It refuses a configuration that sets a probe mode, or `qfex.exec.production_places`
     (0148 item 4).
   - The loopback rule holds only over a direct connector. A caller that proxies its
     connections gives it no loopback origin, as 0132 item 6 has the probe refuse one.
2. **It acts as the probe's codec.**
   - It arms, keeps its epoch open, decodes the private frames, resyncs and settles exactly as
     the codec does under `preprod_probe`.
   - Neither probe-only fence applies. 0145's refusal stays with `production_probe`, and 0148
     item 4's stage fence stays with `production_probe` and its key.
   - What it refuses unsent is what the codec refuses in every mode, the instrument's listed
     shapes (0136) included.
3. **0132's Order of work, amended.**
   - FBC-blcw's refusal of the arm, and FBC-zeb0's rule that a private state frame ends the
     epoch, hold for the recording-only codec (`QfexExec::new`) alone.
   - FBC-zeb0's `exec_codec` `None` is unchanged. Outside either probe mode the factory
     declares `exec: None`, plans no order entry and builds no codec.
4. **0122 item 4's offline synthetic proof.**
   - It includes an `ExecSession` run on this codec through a factory a test defines, whose plan
     names a loopback stub and never a QFEX origin. The named suite and FBC-aecm's tests run it
     this way.
   - No `ExecSession` opens QFEX's own plan outside a probe mode until the record FBC-cnyh
     writes admits it.
5. **What FBC-cnyh's record decides.**
   - The origins this codec admits on production, replacing item 1's loopback rule.
   - The caps the factory declares, and their snapshot source.
   - The resync's trades read on production (FBC-evge), which this record leaves as it is.

## Alternatives

- **Keep the arm refused and the epoch ending with no probe mode until FBC-cnyh:** rejected. The
  codec could not then be run before admission, and FBC-cnyh would admit code it had not seen
  run.
- **Build the codec in FBC-cnyh's change:** not taken. That joins the code and the admission in
  one owner-gated change, and leaves FBC-xf9y (0156) no codec to encode its crossing IOC with.
- **Codec-level scripts only, with no `ExecSession`:** not taken. It would read 0122 item 4
  strictly for this codec, but the named suite's order-entry checks need a session, and the
  place gate's wait for the arm and the resync would go unshown.
- **Admit host names or QFEX's origins now:** rejected. 0132's Alternatives reject a mode with no
  host guard, and 0122 item 4 keeps QFEX's own plan closed until admission.

## Consequences

- FBC-aecm's tests run the codec with no probe mode against the conformance stub, in sessions
  through a factory in `tests/`, and the named suite passes on it.
- The factory is unchanged: a configuration with no probe mode still gets `exec: None` and no
  codec, and a test holds that.
- A consumer that wraps `QfexExec::unprobed` in a factory of its own reaches only a loopback
  origin.
- FBC-cnyh's record replaces item 1's origin rule and item 4's limit when it admits QFEX order
  entry.

## What would show this was wrong

- A path by which a configuration with no probe mode reaches a QFEX origin through this codec
  before FBC-cnyh's record.
- The codec with no probe mode answering any input differently from the `preprod_probe` codec on
  the same loopback origins.
