# 0170 — In Exit, on a venue that declares a reduce-only flag, every place, batch item and amend must carry it, each market keeping the fact its lease names stated when it was armed, amending 0063, 0106 and 0168, augmenting 0060, and superseding 0063's flag-alone alternative for such venues

Status: accepted
Date: 2026-12-04

## Context

- **The window (FBC-zsfz).** Codex's P1 on PR #106 (FBC-pfds): 0066 refuses at submit an Exit
  place, batch or amend once a fill the process applied moved the position, but a fill can land
  after that check, and the venue can fill one of our orders while an Exit command is still on
  its way to the matching engine, which no check in the process sees. 0066's Consequences say
  that only the venue's reduce-only flag stops that order crossing zero. 0063 rule 3 admits an
  exit marked by the OMS's reducing classification alone; its Alternative "Require the venue's
  reduce-only flag alone: not taken" keeps it so.
- **The venues.** Paradex declares `OrderCaps::reduce_only`
  (`crates/venues/fbc-venue-paradex/src/exec/caps.rs:76`); QFEX does not
  (`crates/venues/fbc-venue-qfex/src/exec/caps.rs:108`), where 0156 sizes a crossing intent with
  no flag and 0148 item 5's flatten IOC is classified reducing with none.
- **What the registry keeps of the venue's caps.** Only the nonce scope, in its lease names:
  `LeaseKeys::new(venue, account, &OrderCaps)` takes it from the venue's order caps and never on
  its own (`crates/fbc-oms/src/entry.rs:151`). Its calls that judge an amend, a cancel or a
  resync take `OrderCaps` as an argument; `Registry::place` and `Registry::place_batch` take
  none. Start, Flatten and Wind-down refuse a market the names do not name
  (`ArmRefusal::NotNamed`). Names given again that cover an armed market's held leases
  differently leave it unleased (`StateRefusal::Unleased`) and advance its generation (0060).
- **What an amend carries.** The placement's flag: `permit::amend_shape` copies `reduce_only`
  from the placement (`crates/fbc-oms/src/permit.rs:701`), and the planner never amends an order
  whose flags differ from its quote (`same_flags`).
- **What authorization judges.** Not Exit's admission: the caps, an orphan cooldown's
  suppression (0108) and 0158's refusal (0082 item 3). A command's flags do not change after its
  build.
- **0106's emulated orders.** Where the venue refuses post-only with reduce-only and the quote
  asks to emulate, the order goes post-only without the flag, classified reducing (0106 rule 6),
  and 0106 rule 2 keeps amending it in Exit as the reducer it is. That refusal means something
  only on a venue declaring the flag. Paradex declares no such conflict (0106's Context) and
  QFEX no flag, so no emulated order arises on either today.
- **0168** (FBC-mfcm), landed before this record, cancels in Exit each order the planner holds
  that Exit's admission would refuse as it rests, reading its mark from `OrderRecord::reduces`,
  which a pass also sets from the level's quote (0168 item 1). Orders the planner does not hold
  it leaves to the consumer (0168 item 6).
- **The owner's answer** of 2026-11-17 is quoted under What the owner decides.

## Decision

1. **Where.** A market in Exit armed under lease names built from order caps that declare
   `OrderCaps::reduce_only` (a flag venue, below). On a venue whose caps do not, 0063 and 0066
   hold as written and items 2 and 5 to 7 do not apply. Quoting, Killed and Cancel-only build as
   before, but item 3's rule for names given again holds for every armed market, whatever its
   state.
2. **The rule, amending 0063 rule 3 on a flag venue.** A place, an amend or replace, and every
   batch item is built in Exit only when it carries the venue's reduce-only flag:
   `NewOrder::reduce_only` for a place or a batch item, the placement's flag for an amend, which
   no amend changes. Otherwise it is refused where 0063 rule 3 is judged, after the side and
   before the size and either cap:
   - one classified reducing without the flag (`NewOrder::reducing`, or the amend's `reducing`)
     is refused `ExitRefusal::Unflagged { inst, side }`, a new public variant (a public API
     change);
   - one with neither is refused `ExitRefusal::Ordinary`, as before.

   A flagged order is then judged by 0063 rule 4 and both caps as before; the classification
   still orders a command among the reducing ones and exempts it from nothing (0013 rule 2). The
   rule is judged in the one pre-trade path, where 0063 is: `Registry::place`,
   `Registry::place_batch` (each item), `Live::amend`, and the planner's judgements of a place or
   an amend with some orders ended (0106 rule 7). Authorization does not judge Exit's admission
   again (Context).
3. **How the registry learns the fact, and when it holds** (the owner's "set at arming").
   - `LeaseKeys::new(venue, account, &OrderCaps)` keeps `OrderCaps::reduce_only` as it keeps the
     nonce scope, never given on its own, and `LeaseKeys::venue_reduce_only()` reads it back.
     Neither `LeaseKeys` nor `OrderCaps` has a default.
   - Start, Flatten and Wind-down arm no market the registry's names do not name
     (`ArmRefusal::NotNamed`), so the fact is known before any market arms. Arming a disarmed
     market keeps the names' fact as the one that market is armed under; disarming it forgets
     the fact.
   - A market's places, batch items and amends in Exit are judged under the fact it was armed
     under (item 2), and so are its orders as they rest (item 6).
   - Names given again whose fact differs from the one an armed market was armed under no longer
     cover that market's held leases. As 0060 rules for names that cover them differently, its
     state generation advances, so a place, batch or amend built before is refused at submit
     (`StaleAuthorization::StateChanged`). It builds no place or amend
     (`StateRefusal::Unleased`); Start, Flatten and Wind-down on it are refused
     `ArmRefusal::ReduceOnlyChanged`, a new public variant; and it is disarmed and armed again to
     take the new fact. Its cancels are built as in every state (0012), but no instrument
     cancel-all, since the registry no longer holds its exclusive lease
     (`CancelAllRefusal::NoExclusiveLease`). Names given again with the same fact change nothing
     here, and names given again that state its armed fact once more cover its held leases again,
     as 0060 rules for names that cover them differently, its generation advancing again.
   - The consumer builds the names from the venue's caps (`caps.exec.order`), the ones its
     planner passes as `PlanVenue::caps`, as the samples that trade do today. Nothing checks the
     two against each other (Alternatives).
4. **TestnetRun and CodProbeRun.** Neither declaration reads or changes the fact, and arming's
   refusals (0067, 0140 item 6, 0148 item 3) are unchanged. A testnet run on a flag venue, such as
   Paradex's testnet, needs the flag on every Exit order; the QFEX probe's place stages, on a
   venue without it, keep 0063 for 0148 item 5's flatten IOC.
5. **0106's emulated reduce-only orders.** Emulation applies only to a reduce-only quote on a
   venue that refuses post-only with reduce-only (0106 rule 2), so in Exit it arises only where
   this record applies. An emulated order carries no flag (0106 rule 6). In Exit on a flag venue:
   - its place and its amend are refused: `Unflagged` once they reach Exit's admission, which a
     trading status, a venue mode, nothing left to reduce, an orphan cooldown or 0158's refusal
     may refuse first;
   - one resting is unmarked there (item 6), so 0168 cancels it at the first pass or the first
     `on_fill` in Exit, whichever comes first;
   - the planner never changes a quote's fallback: a maker exit Exit builds there is a quote the
     venue takes post-only with the flag, or the consumer's `ReduceFallback::KeepReduceOnly`
     (flag kept, post-only dropped, 0106 rule 5).

   So 0106 rule 2's amend of an emulated order in Exit is built on no flag venue. Outside Exit
   0106 is unchanged. No venue here is affected today (Context).
6. **0168's mark on a flag venue.** An order is marked as it rests only when placed with the
   venue's flag (`OrderRecord::placed().reduce_only`). A classification, at placement, by an
   amend or by a pass (0168 item 1), does not mark it there. In Exit on a flag venue, 0168 item 1
   therefore cancels every order the planner holds without the flag, read as `Unflagged` when it
   is counted reducing and `Ordinary` otherwise. Orders the planner does not hold are not
   cancelled by it (0168 item 6).
7. **The crossing intent** carries the flag on a flag venue (0110 point 2) and is unchanged; 0156
   applies only where the venue has none.
8. **What it amends, augments and supersedes, for flag venues only, but the 0060 bullet.**
   - **0063:** rule 3, as item 2 says; its Alternative "Require the venue's reduce-only flag
     alone: not taken" is superseded; its first falsifier also reads "on a venue declaring the
     flag, any order built in Exit without it".
   - **0060** (augmented, for every venue): lease names cover an armed market's held leases only
     while their reduce-only fact is the one the market was armed under (item 3).
   - **0106:** rule 2's "an emulated order whose quote is now ordinary is still kept and amended
     within what is left to reduce ... so Exit admits the amend", and rule 6, in Exit, as item 5
     says.
   - **0168:** item 1's mark, as item 6 says.
   - **0066:** its decision is unchanged; the window its Consequences leave is closed by the
     venue for every order built in Exit on such a venue.
   - **0112:** point 2 holds; in Exit on such a venue an order classified reducing without the
     flag is refused by item 2 before the caps.

## What the owner decides

FBC-zsfz's comment of 2026-11-17 records the owner's answer, given in the main session's chat to
"FBC-zsfz: on a venue with a reduce-only flag (Paradex), should every order in Exit be required
to carry it?":

> The owner chose "Yes, set at arming". The registry is given the venue's reduce-only fact once,
> required before Start, Flatten or Wind-down arms a market, with no default. On such a venue an
> Exit place, batch item or amend without the flag is refused. Venues without the flag (QFEX)
> keep 0063 and 0066. The record supersedes 0063's "require the venue's reduce-only flag alone:
> not taken" for flag venues and says what becomes of 0106's emulated reduce-only orders in Exit
> there.

Approving this text (0149) approves items 1 to 8 and the recommended option of each choice
below, which the Decision states; another option changes the items named.

- **(a) Where the fact rides (item 3).**
  - (a1) On the lease names, each market keeping the fact it was armed under. Recommended: it
    comes from the same order caps as the nonce scope; the names are already required before any
    market arms; every `LeaseKeys::new` call already passes the venue's caps, so no arming call
    changes; and a later change of the fact takes effect only through a new arming.
  - (a2) A separate declaration the registry is given once and keeps, required before Start,
    Flatten or Wind-down arms a market and refused otherwise. Closer to "given once" word for
    word, but every registry that arms adds the call (33 files), arming gains a refusal, and the
    fact is given apart from the caps the nonce scope comes from.

  Under either, the fact can differ from the caps the consumer passes its planner, and neither
  is checked against them.
- **(b) 0106's emulated orders in Exit on a flag venue (item 5).** No venue here is affected
  today.
  - (b1) Refused there, and one resting cancelled at the first pass. Recommended: the consumer
    chose post-only over the flag for that quote, and Exit on such a venue needs the flag; the
    consumer can ask for `KeepReduceOnly` itself.
  - (b2) The planner turns such a quote into `ReduceFallback::KeepReduceOnly` in Exit, dropping
    post-only: the level keeps resting, but a taker fill the consumer did not choose becomes
    possible.

On 2026-12-07, in the main session's chat, asked "Take all 11 recommended record choices?" of the
eleven choices put to the owner that day for FBC-mfcm, FBC-s3p2, FBC-zsfz and FBC-rqz0, the owner
answered, quoted exactly: "Yes, all recommended". The owner chose (a1) and (b1).

## Alternatives

- **Keep 0063 on every venue:** not taken; the owner chose the flag.
- **Read the fact from the planner's `PlanVenue::caps`:** not taken. `Registry::place` takes no
  caps, so a place built outside the planner (0148 item 5's flatten IOC, a consumer's own exit)
  would not be judged.
- **Names given again apply their fact to armed markets at once, advancing their generation:**
  not taken. A change from the flag to none would relax Exit on an armed market with no new
  arming; taking the fact only at arming reads "set at arming" as written and fails closed.
- **Refuse a planner pass whose caps' flag differs from the names':** not taken. A refused pass
  builds no cancel either (`PlanError` refuses the whole pass), and 0168's cancels must not wait
  on a configuration check. Exit's admission reads the names alone.
- **One refusal for both unflagged kinds:** not taken. `Unflagged` says the classification was
  there and the flag missing, which tells the consumer what to set; `Ordinary` keeps its meaning.
- **Add the flag by an amend:** not possible; no amend changes a placement's flags (Context).
- **Require the flag in Quoting too:** out of scope. Quoting's reducing orders face the caps and
  0153's check at submit; FBC-zsfz is Exit's window.

## Consequences

- On Paradex every order built in Exit carries the venue's flag, so a fill that races an Exit
  order in flight cannot take the position past zero through it.
- A consumer's exit quotes on a flag venue set `reduce_only`; one classified reducing alone is
  refused `Unflagged` in Exit.
- An order the planner holds from before Exit without the flag is cancelled at the owner's
  Flatten or Wind-down (0168). Orders the planner does not hold (the consumer's own, an earlier
  run's that a resync registered) without the flag rest until the consumer ends them, as 0168's
  Consequences say, and a fill of one can still pass zero.
- Every Exit order on such a venue that shrinks its side's worst case passes the inventory cap
  even past it (0112 point 1), so Flatten past the caps keeps working there.
- Names given again with another fact fail closed: every armed market they cover differently
  builds no place or amend until it is disarmed and armed again, and its cancels go by explicit
  reference.
- A consumer that passes its planner caps declaring the flag while its names do not has Exit
  admit orders classified alone; the names and the planner's caps are two inputs it builds from
  one source.
- **The API.** fbc-oms gains `ExitRefusal::Unflagged`, `ArmRefusal::ReduceOnlyChanged` and
  `LeaseKeys::venue_reduce_only`; two `LeaseKeys` now compare equal only with the same fact. No
  signature changes and no arming call changes: each `LeaseKeys::new` call already passes its
  venue's caps.
- Tests in `crates/fbc-oms/tests/` whose Exit orders are classified without the flag on the
  synthetic venue, which declares it, carry the flag, expect the refusal, or run on a venue
  without the flag in both the registry's names and the planner's caps.
- **Proof**, in `crates/fbc-oms/tests/`:
  - `exit.rs`: on a flag venue a place, a batch item and an amend without the flag refused
    `Unflagged` and the same with it built; on a venue without the flag the classification
    admitting them; `LeaseKeys::venue_reduce_only`; names given again with the other fact, in
    each direction, refusing an Exit place built before at submit, refusing new places
    `Unleased` and arming `ReduceOnlyChanged`, building cancels, and taking the new fact once the
    market is disarmed and armed again; names given again with the same fact moving nothing;
  - `fallbacks.rs`: an emulated order cancelled at the first pass in Exit on a flag venue, its
    quote refused `Unflagged`, and the same level as `KeepReduceOnly` built with the flag;
  - `planner.rs`: an order classified reducing without the flag from before Exit, and an
    ordinary one whose level the Exit book classifies, each cancelled at the first pass on a
    flag venue and kept on a venue without it;
  - `crossing.rs`: past the inventory cap in Exit, an emulated reducer refused `Unflagged` on a
    flag venue and a classified-only reducer refused by the inventory cap on a venue without it
    (0112 point 2).

## What would show this was wrong

- On a flag venue, an order built in Exit without the venue's flag, or one the planner held
  without it left in Exit with no cancel of it built, in flight or waiting for its
  acknowledgement, after a pass or an `on_fill` that saw it.
- On a venue without the flag, an Exit order the classification marks refused for want of a
  flag.
- A market that built a place or amend while the names last given stated a fact other than the
  one it was armed under.
- An owner's exit that could not be sent on a flag venue because no shape the consumer has
  carries the flag there (a venue mode or flag conflict refusing it on every one).
- A flagged order built in Exit that took the position past zero: the venue does not enforce its
  flag (0112's falsifier too).
