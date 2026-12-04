# 0166 — QFEX order entry is admitted on production for owner-supervised sessions on one account, its resync trusted only at an empty start, amending 0122, 0123, 0132, 0135, 0143, 0147, 0156, 0163 and 0164, augmenting 0109, 0117, 0159 and 0165

Status: accepted
Date: 2026-12-03

## Context

- **What waits for this record (FBC-cnyh).** 0117's evidence; 0122 item 4's order, fill and
  resync truth, private conformance, human review and owner-authorized provider acceptance; 0132
  item 4's drop test and item 5's trustworthy resync, on four kinds of evidence; what 0163 item 5,
  0164 item 11 and 0135 item 3 leave to it; and FBC-a4wm and FBC-xf9y (0156 item 8).
- **The evidence**, all from production under `production_probe`; none from pre-production, which
  item 1 leaves out. Each run rests on conditions the probe cannot check:
  - `fixtures/qfex/exec-recorded/arm-production/` (2026-11-13), stage one's arm on the primary
    account and one subaccount: 0144 item 2 (`arm-production/report.md:9`);
  - `fixtures/qfex/exec-recorded/hold-production/` and `first-run/` (2026-11-15), the liveness
    hold on the primary: 0144 item 2 and 0146 item 3 (`hold-production/README.md:113-119`);
  - `fixtures/qfex/exec-recorded/drop-production/`, `places-production/` and `pages-production/`
    (2026-12-02), one place-stage run on both accounts: 0159 items 2 to 5 and 8, `--sole-trader`,
    which no other run declared, and `--reconciled none` (`drop-production/report.md:931-932`);
  - `fixtures/qfex/exec-recorded/trades-by-order-production/` (2026-12-03, FBC-0hkx), 0164 item
    11's read-only capture: 0159 items 2 to 5 and 8 (its `README.md:103-112`).
- **0117's pieces.**
  - **Authentication (FBC-77aa).** Every connection authenticated; the ten place-stage sessions
    made one attempt each and none failed (`drop-production/report.md:465-762`, each session's
    "Ended by" line). A refused login and the authentication deadline were not met.
  - **Outcomes (FBC-jxau, FBC-jdj7).** Each of 12 arms got an `ack` echoing it, and no session an
    `err` (`arm-production/README.md:11`, `evidence.json`'s `sessions[]`). A post-only
    place got `ACK` and rested; the crossing post-only `ACK`, then `CANCELLED`, no fill; each
    limit IOC `ACK`, `FILLED` (read live as filled whole), one `fill_response`; each cancel a
    `CANCELLED`; every one echoed its client id byte for byte (`places-production/README.md:35-78`,
    `pages-production/README.md:39-46`), and fbc-venue-qfex's `tests/exec_recorded.rs` replays
    them through today's codec. Historic orders listed X, Y and the IOCs within 2 s to 53 s of a
    read's start and were not read for the other orders (`drop-production/report.md:418,444`).
  - **Not in the committed captures:** a reject status, an amend, a partial or maker fill
    (FBC-erp4's maker fill was on a run not committed), an expired IOC, an `Unknown` place, a
    plain limit GTC, a short position (each fill bought, its flatten sold), and what an
    `order_response`'s `quantity_remaining` states, a `CANCELLED`'s included: the scrub zeroed
    every number (`exec_recorded.rs:901-904`).
  - **Cancel-on-disconnect.** The drop test passed on both accounts: a graceful close cancelled
    X and an abrupt drop Y, acknowledged post-only orders resting since their `ACK`s
    (`drop-production/README.md:39-69`). Not measured: an arm-time cancel and its report, a drop's
    reach over an earlier connection's order, other connections and accounts (`:79-87`), a
    process exit, a place unacknowledged or `Unknown`, and an armed account under a close by QFEX
    with no code, seen in what the owner reported as an outage (`hold-production/README.md:73-93`).
  - **The resync.** Each of the ten place-stage resyncs read one short, empty `get_user_orders`
    page beside `open_orders` 0 (`drop-production/report.md:427-428,453-454`); none listed an
    order, read a full page or followed a reconnect.
  - **Conformance** passes on the factory under `preprod_probe` (`tests/conformance.rs`) and on
    the codec with no probe mode (`tests/unprobed.rs`). **Rates:** no run counted a provider rate
    refusal (`evidence.json`'s `provider_rate_refusals`, `hold-production/README.md:63`,
    `trades-by-order-production/README.md:71`); 0135 item 2's tests are the evidence (item 13).
- **0132 item 5's four kinds.**
  - **Pages across forced boundaries, orders moving: not shown.** At a page size of 1, pages 0
    and 1 listed P2 (newest first), pages 2 and 3 after P1's cancel were empty, and the walk ran
    after the last cancel (`pages-production/README.md:47-57`). The comparisons' page size is not
    recorded, so whether any of them crossed a boundary is unknown.
  - **`open_orders` agreeing with the pages at rest: shown only with nothing open**; REST's count
    was never seen above 0 (`pages-production/README.md:58-68`).
  - **A measured lag: not resolved.** All 26 comparisons agreed at their first read, ending
    1420 ms to 2199 ms after their clock's start (`evidence.json`'s `first_agreed_ms`): the
    submit for X, the crossing post-only, the taker IOC and P1 to P3 and their cancels
    (`crates/fbc-examples/examples/qfex_preprod_probe/stage.rs:4805,7278,7472,7606`), the
    comparison's own start for each flatten IOC and the stop's cancels (`stage.rs:4531,5824`).
  - **Positions following fills: shown on 4 whole fills**, long then flat: a `position_response`
    followed each, REST's position equalled the registry's after each taker IOC (`compare.rs:32`)
    and REST read flat after each flatten (`places-production/README.md:45-63`).
- **The code today.** With no mode the factory declares `exec: None` and plans no order entry
  (`crates/venues/fbc-venue-qfex/src/lib.rs:187-193,247-250`). The caps declare `Untrustworthy`,
  a zero lag bound, `AccountWide` with no disarm, no cancel-all and a 1.5 s risk window
  (`src/exec/caps.rs:59,152,160`), under `Readiness::Record` (`src/caps.rs:95`), which nothing
  outside the caps reads and at which Paradex trades (`fbc-venue-paradex/src/factory.rs:512`). A
  `CANCELLED` is pushed `Canceled(Venue)`, filled to `quantity` less `quantity_remaining`
  (`src/exec/private.rs:433-451,520-525`; fbc-oms `src/record.rs:1123`). No market can Start: an
  untrustworthy resync seeds nothing (0055, fbc-oms `src/resync.rs:727-733`), and a hand seed
  arms only in a testnet or probe run (0067, 0140 item 6, 0148 item 3).

## Decision

This meets 0117 for one mode, amending and augmenting, for it alone, the records items 7, 11 and
15 name; under either probe mode or none each stands as written. It supersedes nothing.

1. **What is admitted.** QFEX order entry on production under `production_supervised`, for
   owner-supervised sessions on one account (items 9, 10); not pre-production or unattended runs.
2. **The mode.** `qfex.exec.mode` takes a third value, `production_supervised`, not a probe mode;
   absent still means market data only (0132 item 6), any other value is an error naming the
   key. Its guard is `production_probe`'s (0143 item 2): the three production origins exactly,
   or all three IP loopback over a direct connector the consumer ensures (0163 item 1). The
   factory declares item 5's caps, plans the account's trade socket (0132 item 2) and builds the
   codec with no probe mode with item 4's fences. `qfex.exec.production_places` is refused (0148
   item 4); neither 0145's refusal nor that item's fence applies; `QfexExec::unprobed` stands.
3. **Its settings.** 0132 item 6's three and 0122 item 1's account binding, none defaulted, with
   `qfex.exec.rpc_timeout` at least the 1.5 s risk window: limit IOCs were acknowledged after
   613 ms to 624 ms (`places-production/README.md:64-66`), and a deadline the 500 ms floor admits
   could end such a place `Unknown`. This applies FBC-1oi7's floor here; FBC-1oi7 stays open for
   the probe modes. The resync's deadlines follow 0164 item 9.
4. **The fences.** Under this mode the codec:
   - **(a) Serves one connection epoch.** Its second or later `on_open` writes nothing, the
     authentication included, and ends the epoch, counted, so it never authenticates, arms,
     resyncs or places again. A connection may still open as the pacing allows (rule (a)).
   - **(b) Starts empty and flat.** It ends its epoch before `ResyncEnd`, counted, when the
     resync's page lists any row (an order, ours or not, a TWAP, a stop order, a row on a symbol
     not held), or a row of its `GET /user/positions`, on any symbol, counts `open_orders` above 0
     or states a non-zero position. 0058 then places nothing, and nothing is seeded.
   - **(c) Takes no filled part from a cancel.** The order update it pushes for a `CANCELLED` or
     `IOC_CANCELLED` carries `cum_filled` 0, set in `src/exec/mod.rs`'s `on_decoded` after 0162
     item 2 has read the frame's own fields, as it still does; fbc-oms keeps the larger part an
     earlier `FILLED` or `IOC_PARTIALLY_FILLED` stated (fbc-oms `src/record.rs:1123`). Never
     `quantity` less the unmeasured `quantity_remaining`, which read as zero would make each
     cancel an owed phantom fill. Fills settle by `fill_response`. The cost: a part filled before
     an end that no such status stated counts nowhere until its `fill_response`, which may trail
     the end (FBC-tfxk), so the inventory cap and Exit miss it meanwhile (fbc-oms
     `src/record.rs:704-714`). Rule (d) covers it only when the market's position update comes
     after that fill, as in every capture; how long a `fill_response` may trail is unmeasured
     (item 16). Otherwise rule (c)'s stream check or the next start's fence (b) shows it.
5. **The caps.** `probe_exec_caps()` (`src/exec/caps.rs`) with `SnapshotSource::Trustworthy`
   (item 6) and a `snapshot_lag_bound` of 6 s (item 7); every other value keeps its citation
   (FBC-jdj7), and FBC-siz1 stays deferred. The ceiling stays `Readiness::Record`, which no crate
   here reads, so 0117's "read-only ceiling" limits nothing; the admission's limits are these.
6. **The resync is trustworthy under this mode, on this record's condition, which the owner
   takes by approving this text (0149)**, amending 0132 item 5's declaration as 0094 did.
   - **What is trusted:** one snapshot per process, before any place (fence (a), rule (a)), read
     after the arm (`crates/fbc-runtime/src/exec_session.rs:1819-1840`), its page empty and REST
     counting no open order and no position (fence (b)), as 10 of 10 resyncs and 40 of 40 whole
     reads of the place-stage run showed (`drop-production/report.md:13-52`). REST's count, never
     above 0, is a cross-check; the start rests on the empty page and the owner's check.
   - **Not needed:** 0132 item 5's first two kinds, the snapshot being unpaged and empty, so
     0132's Alternative on paging a moving set does not reach it; nor a resolved lag, no order of
     the process preceding the snapshot. Both stay unshown. **Positions following fills** rests on
     the 4 fills shown and rule (c)'s stop; fence (b) seeds no short.
   - **In fbc-oms** every market is seeded flat, unlisted ones as flat (0055, fbc-oms
     `src/resync.rs:121,1094`), so Start, Flatten and Wind-down need no hand seed. With no later
     trustworthy snapshot (fence (a)) the ladder counts no absence (0109), 0158 lifts nothing by
     one, retention keeps an ended order the bound longer (0157), and 0165's view gates nothing.
7. **The lag bound: 6 s, augmenting 0109.** No lag was resolved; the largest first agreeing read
   ended 2199 ms after its submit, speed bump included. 6 s, over 2.7 times that, is Paradex's too;
   a longer bound only keeps an ended order counting longer (0109's Alternatives). 0109's
   "measured lag ..., with margin" reads as this upper bound.
8. **Cancel-on-disconnect.** `AccountWide` with no disarm stands on 0132 items 1, 2 and 6 and the
   drop test, and 0121 holds (`exec_session.rs:1973-1979`). Shown: a graceful close and an abrupt
   drop each cancelled an acknowledged resting order, on both accounts. No earlier connection
   (fence (a)), no open order at the arm by the owner's check and none after it by the resync
   (fence (b)), one connection (item 9), and rule (k) ends a lost one. Not measured: whether a
   close, a drop or a process exit reaches a place unacknowledged or `Unknown`, left to rule (f).
9. **The supervised-only conditions**, the owner's to keep; the library cannot check them.
   - **Presence** for the whole session, able to Kill. No app session opens during it: 0159 item
     5's hand actions in QFEX's app come only once the session has ended and the proxy has
     restarted (rule (k)).
   - **One account.** Sessions trade the subaccount the place-stage run named alone (the owner's
     choice (a)), one of the two the runs covered, named by role, never by id. The arm, the place
     stages and FBC-0hkx's capture ran on it; the hour-long hold ran on the primary alone, so rule
     (j)'s ping figures are the primary connection's, and 0164's offset was shown on the primary
     alone (item 12). 0132 item 4's bar on admitting QFEX for more than one account of a user
     stands as written, as 0159 item 9 reads it.
   - **One process, one connection.** The owner's word stands in for 0123's owner lease, as 0159
     item 10 has it, beside one `RateLimiter::for_user`; one order-entry connection, and nothing
     else trading or connecting to any account of the user (0121, 0132 item 2).
   - **The whole user.** 0159 items 2 to 5 hold for each run, the consumer in the probe's place,
     and every start is a new run: every client stopped; every account, the traded one included,
     cleared and checked in QFEX's app to hold no position and no open order, TWAP or stop order;
     the start 60 s or more after that check; after the run, 0159 item 5's steps, its read the
     probe's hold-only run (`--production --hold-secs 5`) configured to name the traded account
     (`QFEX_SUBACCOUNT_ID` when it is the subaccount), reading every account it names (0144 item 1).
   - **No hand seed.** A consumer's registry never declares `TestnetRun` or `CodProbeRun`.
10. **The run rules.** The consumer enforces each; each names the work it stands in for.
    - **(a) No reconnect, one session.** One `ExecSession` per process, never a new one over the
      old registry; a restart is a new process with a fresh registry and codec. The pacing defers
      a second attempt past the span (a day's floor, ceiling and window and a budget of 1, as
      `stage.rs:2178` has it; zero is refused, `crates/fbc-runtime/src/pacing.rs:76`). At the
      first `ExecHandler::on_epoch_end` the consumer ends the session, prints every order its
      registry counts resting or `Unknown` by client id and venue id, and alerts the owner, who
      takes rule (f)'s tail before restarting. For FBC-dyo3, FBC-tfxk (within the session,
      fbc-oms's exposure of an ended order whose `FILLED` stated the part, `src/record.rs:704-714`,
      and rule (c)'s stream check cover its race; after an end, fence (b) at the next start and
      rule (f)'s look do; 0164 item 3 takes effect only once a record admits reconnects), FBC-laxi
      and FBC-dmlw; FBC-066c and FBC-41iu cannot arise under `AccountWide`
      (`exec_session.rs:2106-2117`).
    - **(a2) Start**, only after: this process's discovery; the arm accepted at Final; fence (b)
      met, every market seeded flat; no order without a client id (0154) or not ours (0158); each
      streamed position equal to its seed; the market and namespace leases and a `CidMint`, no
      account lease (no nonce scope); the operator's caps (0113). This replaces the plan's sweep:
      an order or position fence (b) meets is closed by hand, with no connection armed (rule (k)).
    - **(b) One submission path:** `Link::submit`, never the shard host's `Decide` ladder
      (FBC-tpyv, FBC-0vjl).
    - **(c) Stops**, by rule (f): a request, place or cancel answered `Unknown` at the codec's
      deadline (`src/exec/mod.rs:1507-1517`); a stream-check difference not cleared once the
      fills arrive; a fill the ledger refuses (`Link::take_fill_refusals`); a decode error; an
      order of ours a `CANCELLED` ended that no cancel of ours named, its place not refused first
      by 0162 item 2 (pushed `Canceled(Venue)`, `private.rs:441`, which fbc-live's
      `Link::cancels_not_ours_seen`, reading only `Canceled(Requested)`, never notes:
      `fbc-live/src/link.rs:1802-1823`); an order not ours shown (`Registry::not_ours_shown`); a
      refused login or the authentication deadline; a provider rate refusal; a silence (0160); a
      limit IOC not ended one `qfex.exec.rpc_timeout` after its `ACK`; a limit IOC's remainder
      ended by a `CANCELLED` after a `FILLED` that stated a part, QFEX's documented IOC remainder
      (0164 item 2), which is rule (m)'s unmeasured partial fill. A downgrade raises an alarm.
      For FBC-rqz0 and FBC-39up.
    - **(d) Exit in two phases.** The owner's Flatten or Wind-down puts the market in Exit, and
      every order of ours from before Exit is cancelled by venue id and seen to end (FBC-mfcm);
      once the 1.5 s risk window has passed since the last such end, a position update of the
      market has arrived after it, and the streamed position equals the inventory (fbc-live
      `reconcile::unreconciled`), only post-only orders on the reducing side,
      through the planner, under Exit and both caps. 0148 item 5's flatten IOC stays the probe's;
      the planner refuses crossing intents on QFEX until FBC-a4wm lands (fbc-oms
      `src/planner.rs:1432-1437`, 0156 item 8). Or the owner Kills, ends the session, restarts the
      proxy (rule (k)) and closes by hand, no connection armed. For FBC-a4wm, FBC-xf9y, FBC-mfcm.
    - **(e) Nothing else trades or connects** to any account of the user (item 9; FBC-vszp).
    - **(f) The stop sequence.** Kill; the session stays open until every place written is
      answered or past its deadline (item 3); Kill's cancels by venue id and fbc-live's `Sweep`
      to `SweepEnd::AtStop` within the consumer's wait, reaching acknowledged orders alone (QFEX
      declares no cancel-all, no cancel before `ACK`); a graceful close (item 8). A place still
      unacknowledged or `Unknown` is not shown reached: the consumer prints every order its
      registry counts resting or `Unknown`, by client id and venue id, then come rule (k)'s
      restart and the owner's look at every account, cancelling by hand what rests. For FBC-s3p2.
    - **(g) No self-trades.** Before an order that could cross, ours on the other side are
      cancelled and seen to end, or it is not sent (0148 item 6): no self-trade prevention is
      claimed (FBC-siz1), and a fill is keyed by its trade id alone (fbc-core `src/event.rs:362`).
    - **(h)** The journal stays local (balances and `request_id` in clear; FBC-iqmf, FBC-qs4d).
      **(i)** Each discovery reads trading status; repeated rejects are a rule (f) stop (FBC-64hq).
    - **(j) Liveness.** 0160's silence window exceeds, with margin, the first ping's 10048 ms
      after authentication and the longest gap between pings, 11208 ms
      (`hold-production/README.md:45-57`). No rotation: `max_conn_lifetime` is `None`.
    - **(k) The proxy.** Order entry goes through a SOCKS5 proxy whose connections to QFEX leave
      from a host the owner controls, other than the consumer's; after each process ends, and
      before any hand action or start, the owner restarts it there (0159 item 5, 0160).
    - **(l) Span and ledger.** Each session ends by rule (f), over within 3600 s of its open, the
      longest connection measured (`hold-production/README.md:55-57`); the fill ledger's age bound
      exceeds that and its count bound the fills a session can see, as 0132 item 5 has the probe's.
    - **(m) Two shapes.** Every place is a post-only GTC or a limit IOC, as production showed (each
      IOC filled whole; a partial fill and an expiry unmeasured, rule (c)); never a plain limit
      GTC, whose way from the speed bump to a resting remainder is unmeasured.
11. **0156 item 8, amended** (the plan said "augment"; its words are replaced). FBC-a4wm, FBC-xf9y
    and FBC-mfcm block the unattended admission (item 16), not this one; neither FBC-a4wm nor
    FBC-xf9y blocks FBC-vvit, and FBC-mfcm still does. 0156's Alternative "a 24/7 disaster stop
    cannot wait for the owner" binds unattended running. Until they land, rule (d) holds for
    every entry into Exit.
12. **0164's per-order trades read is admitted** on FBC-0hkx's capture
    (`trades-by-order-production/README.md:58-101`); on the subaccount, which showed no offset,
    the `order_id` filter decides the rows and 0164 item 7 ends a full page adding no trade. Under
    fence (a) it is never sent (0164 item 4); a record admitting reconnects judges it again.
13. **Rates (0135 item 3).** These synthetic tests prove the charges and `RateLimited` replies:
    - `crates/venues/fbc-venue-qfex/tests/rate_topology.rs`,
      `private_buckets_share_across_accounts_but_not_provider_users` (FBC-bg3p);
    - `crates/fbc-runtime/src/ratelimit.rs`,
      `one_provider_user_budget_covers_primary_and_subaccounts_across_threads` (FBC-e5bd),
      `qfex_provider_refusal_holds_the_shared_bucket_without_spending_cancel_reserve` and
      `unknown_provider_echo_holds_frames_even_without_a_matching_bucket` (FBC-ywjb);
    - `crates/fbc-runtime/src/session_core.rs`,
      `provider_rate_effect_updates_the_shared_budget_without_writing_or_answering` (FBC-ywjb);
    - `crates/venues/fbc-venue-qfex/src/rate.rs`,
      `each_mapped_type_has_its_bucket_and_nothing_else_does`,
      `only_the_two_documented_forms_give_a_hint` and
      `an_echo_is_found_literally_or_behind_ascii_escapes` (FBC-zeb0);
    - `crates/venues/fbc-venue-qfex/tests/private_codec.rs`,
      `every_documented_rate_refusal_holds_the_budget_and_settles_or_reconnects_nothing`,
      `a_hold_reaches_the_budget_the_primary_and_its_subaccounts_share`,
      `a_frame_kept_whole_answers_live_as_its_blanked_bytes_answer_in_replay` and
      `an_auth_failure_a_missing_auth_reply_and_a_malformed_frame_each_end_their_own_epoch_only`
      (FBC-zeb0);
    - `crates/venues/fbc-venue-qfex/tests/private_orders.rs`,
      `each_supported_place_encodes_the_documented_add_order_frame_for_the_selected_account_with_its_charge`,
      `cancel_and_get_order_by_venue_uuid_encode_exactly` and
      `the_charges_reach_the_provider_users_shared_buckets` (FBC-blcw);
    - `crates/venues/fbc-venue-qfex/tests/probe_settle.rs`,
      `an_err_echoing_the_arm_rejects_it_and_a_rate_limited_one_holds_for_its_hint_and_settles_nothing`
      and `a_rate_limited_arm_echo_holds_every_frame_budget_for_its_hint_or_the_declared_window`,
      with `tests/probe_resync.rs` (FBC-jxau);
    - `crates/venues/fbc-venue-qfex/tests/rate_end_to_end.rs`,
      `every_frame_the_codec_writes_carries_its_documented_weight_in_the_bucket_trade_rate_maps`
      and `two_accounts_of_one_provider_user_hold_what_each_refusal_names` (FBC-p7rn).

    No `RateLimited` was recorded, so nothing reopens 0123 or 0126. This shows what the adapter
    does, not that QFEX admits what the local budget does (0128); rule (c) stops on any refusal.
14. **FBC-vszp** (another client's order on `order_responses`) stays unanswered. This record
    departs from its premise, an answer before any trustworthy declaration: it rests on rule (e),
    declares no cancel-all and trusts only an empty start, reading no stream's completeness.
    FBC-vszp now blocks the record admitting a QFEX cancel-all, reconnects or unattended running.
15. **How earlier records read under this mode.** **0117** is met (item 5). **0122 item 4**'s
    "`caps.exec: None`" reads: unless a probe mode or this one is set; its order and fill truth is
    the Context's outcomes and fence (c), its "complete" resync truth item 6's empty start, its
    private conformance the suite, its human review and provider acceptance the owner's runs and
    approval (0149). **0123**'s owner lease is the owner's word (item 9). **0132** item 4's last
    bullet is met, its sentence on more than one account standing; item 5's "a later flip ... on
    pre-production evidence", like **0135 item 3**'s, reads as this production evidence, item 5's
    declaration amended by item 6; item 6's list of values, like **0143** item 2's, admits the
    third. 0143 item 2's "A configuration with no probe mode stays `exec: None`" reads: no mode;
    its item 4's "but `production_probe`'s": but either production mode's. **0147 item 2**: a
    resync row on a symbol not held, and a positions row counting an order or a position, end the
    epoch (fence (b)), not left out and counted. **0159** items 2 to 5 extend to these runs.
    **0163** item 1 stands for `QfexExec::unprobed`, item 5 answered by a mode, not by replacing
    item 1; item 2's "exactly as ... under `preprod_probe`" and its falsifier hold but for fences
    (a) to (c), and items 3 and 4 now exclude this mode too. **0164** item 1's guards gain fence
    (b), its "seeds no position" holds for an untrustworthy snapshot alone, item 2's rule for a
    `CANCELLED` reaches the order update (fence (c)), and item 12 answers item 11. **0165 item
    7**: trustworthy here, but with no instrument cancel-all the view still gates nothing.
16. **What the unattended admission waits for.** A later record, lifting item 4's fences and
    rules (a), (d), (k), (l) and (m), waits for:
    - FBC-vvit and its open blockers, FBC-rqz0, FBC-tpyv, FBC-0vjl and FBC-s3p2 among them;
      FBC-a4wm, FBC-xf9y and FBC-mfcm (item 11); FBC-dyo3, and FBC-tfxk for the probe codec;
      FBC-vszp (item 14), FBC-64hq, FBC-dmlw, FBC-laxi, FBC-39up, FBC-iqmf, FBC-qs4d, FBC-siz1;
    - captures of 0132 item 5's first two kinds with orders resting and moving between pages, a
      lag measured as a lag, maker and partial fills, an expired IOC, a short position on REST and
      the stream, a plain limit GTC, what a live `CANCELLED`'s `quantity_remaining` states, and
      how long a `fill_response` may trail its order's end;
    - a run measuring an arm-time cancel and its report, a drop's reach over an earlier
      connection's order, whether a close, a drop or a process exit reaches a place not yet
      acknowledged or `Unknown`, a server close's effect on orders and a connection past an hour;
    - a provider-user owner lease (0123), cross-account evidence before more than one account of
      a user (0132 item 4), and pre-production evidence before pre-production.

## What the owner decides

On 2026-11-17, asked in the main session's chat "Should QFEX go-live wait for the library's
live-safety set (FBC-vvit)?", the owner answered, quoted exactly: "Yes, wait for it". On 2026-11-25,
asked "Do you accept the plan's four key decisions as recommended?" of that day's QFEX minimum-path
plan, the owner answered, quoted exactly: "Yes, all four". FBC-cnyh's comment of 2026-11-26 records
the four: supervised runs without waiting for FBC-vvit; FBC-dyo3 and FBC-tfxk dropped under the
never-reconnect rule; FBC-a4wm, FBC-xf9y and FBC-mfcm deferred, "a supervised Flatten runs in two
phases, or the owner Kills and closes by hand"; the QFEX chain first. Approving this text (0149)
approves the Decision, the departures below and the option the owner chose for each choice.

**Where this departs from the 2026-11-25 plan.**

- The start-up sweep (a2) becomes an empty, flat start (fence (b), item 9, rule (a2)), where the
  plan's restart re-read whatever was held: a sweep leans on an unmeasured arm-time cancel and on
  `open_orders` at rest, never seen above 0, and a short's sign was never seen.
- Three codec fences (item 4), new rules (k), (l) and (m), the 1.5 s deadline floor (item 3), and
  rule (d)'s wait before phase two.
- Rule (f) leaves a place unacknowledged or `Unknown` to the owner's look, not to a drop or exit.
- All-loopback origins for a test stub (item 2), beside FBC-cnyh's "only on QFEX's documented
  production origins"; over a direct connector they reach no venue.
- The flip rests on this record's condition (item 6), not on one the owner stated.

**Choices.**

- **(a) Which account (item 9).** The primary account, recommended, which every run covered, the
  hold (`hold-production/README.md:7`) and 0164's offset included; or the subaccount the
  place-stage run named, which passed the same stages. The owner chose the subaccount.
- **(b) The readiness ceiling (item 5).** `Readiness::Record`, as Paradex's, recommended: nothing
  here reads it, and `Live` would read as the unattended admission. Or `Readiness::Live`, which
  0135 item 3 allows; it matters only if the owner's consumer gates on the ceiling.
- **(c) Whether to admit now (items 1 to 6).** The flip inside the fences, recommended: without
  it no production market can Start (0055, 0067), and the fences keep the trusted snapshot to
  what the runs showed. Or no flip: production stays `exec: None`, each gap filed as a ticket.

On 2026-12-04, in the main session's chat, the owner answered, quoted exactly: to (a), "The named
subaccount"; to (b), "Record (Recommended)"; and to "Do you approve record 0166's text as drafted
(the file just sent), admitting QFEX order entry on production now for supervised sessions inside
its three fences, with the options you chose above?", "Approve as drafted (Recommended)".

## Alternatives

- **Hand-seed under `Untrustworthy`:** rejected, as 0094 rejected it for a live venue (0067).
- **Trust every resync, as Paradex's:** rejected. 0132 item 5's first two kinds were not shown,
  and 0132's Alternative stands for a paged or populated snapshot.
- **Both accounts, one at a time:** rejected. 0132 item 4 and 0159 item 9 bar more than one
  account of a user without cross-account evidence, and FBC-cnyh's scope leaves it out.
- **A consumer's crossing flatten IOC, as 0148 item 5's:** not taken. It goes beyond the owner's
  answer of 2026-11-25 and outside 0005's one planner; FBC-a4wm brings it through the planner.
- **An absent mode meaning production:** rejected; 0132 item 6 makes it market data only.
- **The three production origins alone:** not taken; testing the fences on the factory needs a stub.
- **A bound of 3.3 s, 1.5 times the largest read:** not taken; none of 26 lagged, and longer
  costs only retention. **Wait for FBC-vszp:** not taken; it needs another client the runs forbid.

## Consequences

- **What this enables.** A consumer may open QFEX's plan on production under
  `production_supervised`; its start-up resync seeds every market flat, and Start, Flatten and
  Wind-down arm with no hand seed. Rule (m) keeps it to the two shapes production showed.
- **What guards it.** fbc-oms's caps and kill switch on every order command, the leases, 0121,
  0058's gate, 0160's alarm, items 3 and 4; the probe modes, 0145 and 0148 item 4 are unchanged.
  Items 9 and 10 are the consumer's and the owner's: the library has no never-reconnect pacing,
  epoch-end cause (FBC-dmlw), positions read in a session (FBC-rqz0), cancel-not-ours reading of
  QFEX's `CANCELLED` (rule (c)) or reader of the ceiling. FBC-066c, FBC-41iu and FBC-7pso cannot
  arise on one `AccountWide` connection.
- **Tickets filed with this record:** the unattended admission's record, a provider-user owner
  lease, a capture and a run of what item 16 lists as unmeasured, and what the readiness ceiling
  gates, on QFEX and Paradex. FBC-vszp's acceptance is edited (item 14), FBC-cnyh's names the mode
  and the loopback stub, and FBC-lqa8 closes superseded by FBC-cnyh on main (0135 item 4).
- **Order and docs.** FBC-0hkx lands first, and 0165 has (`a204c71a`). `src/lib.rs`, `src/probe.rs`
  and `src/exec/{mod,caps,private,resync}.rs` in `fbc-venue-qfex` cite this record; README.md's
  QFEX row and AGENTS.md's Layout name the mode.
- **Proof.** In `crates/venues/fbc-venue-qfex/tests/`, `supervised.rs` holds the caps, the bound
  against every `first_agreed_ms` in `drop-production/evidence.json`, the guard, the settings and
  the citations; `supervised_session.rs`, against the conformance stub, holds each fence (for
  (b), a non-zero position on a symbol not held; for (c), a `CANCELLED` with `quantity_remaining`
  0 leaving `fills_behind` false and Exit admitting a reducing order, and a post-only's
  `CANCELLED` stating a part filled, before any `fill_response`, accepting it at Final), a
  `CANCELLED` no cancel of ours named reaching the handler as `Canceled(Venue)`, no outcome, and
  a rehearsal in which a registry with no run declaration is seeded, Starts, Kills and Flattens;
  the probe guards', fixtures', conformance and `unprobed.rs` tests stay.

## What would show this was wrong

- An order resting that a start-up resync under this mode did not list, with `open_orders` 0, as
  QFEX's app, a fill or a cancel shows: `Untrustworthy` again, in a new record.
- REST positions at a start that differ from QFEX's app, or a streamed position the inventory
  does not hold once every fill has arrived: positions do not follow fills.
- An order of ours resting after an armed connection's graceful close or drop, or after the stop
  sequence (0132's falsifiers).
- A place unacknowledged or `Unknown` at the stop that the owner's look finds resting or filled
  after the connection ended: rule (f) does not reach it, and a new record decides the stop.
- A part filled before a cancel that nothing showed by the next start: fence (c)'s cost uncovered.
- A phase-two reducing fill that leaves the position past zero: rule (d)'s wait is too short.
- On an account nothing else trades, a post-only GTC of ours ended by a `CANCELLED` that no
  cancel of ours named, 0162 item 2 did not refuse, and no fill or margin event of QFEX's
  preceded: a lingering connection, another account's protection or another client, so rule (e)
  or (k) is wrong. An IOC's remainder and QFEX's documented reduce-only conversions show
  neither.
- A codec under this mode that authenticates, arms, resyncs or places on a second epoch, pushes
  `ResyncEnd` after a page that listed a row or a positions read that counted an order or stated
  a position, or raises an order's cumulative fill from a `CANCELLED`.
- An origin other than the production three or all-loopback passing this mode's guard, a
  configuration with no mode reaching order entry, or `production_probe` placing without its key.
- A `RateLimited` on traffic within the declared budget (0123, 0126). Admission then stands only
  as far as the record answering it allows (0135 item 3).
- An `ACK`, end or fill echoing a client id not byte for byte, or a refusal after an `ACK`
  outside the 1.5 s window and not explained by 0162.
- A page listing an order the stream ended more than 6 s earlier, or omitting one the stream
  acknowledged more than 6 s before it, in any later read (0109's falsifier).
