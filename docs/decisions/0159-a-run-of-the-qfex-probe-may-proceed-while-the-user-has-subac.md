# 0159 — A run of the QFEX probe may proceed while the user has subaccounts the configuration does not name, on the owner's confirmation that each is empty and idle from before the run until the owner's look after it, amending 0123, 0132, 0135, 0143, 0144, 0146 and 0148, augmenting 0151

Status: accepted
Date: 2026-11-28

## Context

- **What every run rests on, and what changed.** The probe reads the accounts its configuration
  names and sends no `GET /user/subaccounts` (0144 item 1). In its place, 0144 item 2 has the
  owner confirm before each run "that the user has no subaccount the configuration does not
  name", and on that rest the liveness hold (0146 item 3) and the place stages' rule that no
  order of ours meets another on the accounts not named (0148 item 6, 0151 item 1). The owner has
  said that the user has such a subaccount, so no run of the probe, stage one, the hold or
  FBC-9sk2's place stages on production, can be made under those records as written (FBC-yepi).
- **How such a subaccount can reach a run.** The probe never connects to it. QFEX's subaccounts
  page says a user's subaccounts share "a common email and login", yet act as separate accounts
  for order entry and margin. Such a subaccount can still reach a run in four ways:
  - **The rate budget.** QFEX keeps its general and cancel buckets per provider user, across
    every connection, key and account (0123; 0128 gives each bucket's window as 60 s), and the
    probe's limiter counts only its own traffic (0123). Any traffic on such a subaccount, a read
    included, can bring a provider refusal the probe did not cause, a stop in a place-stage run
    (0148 item 8), and leaves 0135 item 2's verdict without the user's other journals (item 8).
  - **Arms and cancel-on-disconnect.** The arm carries no account identifier (0132 item 3), so an
    `ack` of an arm sent on such a subaccount could be read as ours and open 0058's gate: hence
    0132 item 7's one arm at a time across the provider user. Whether an arm or a drop reaches
    another account of the user is not measured (0132 item 4); if it does, ours could cancel its
    orders unseen, and its could cancel X or Y, which the drop test would read as its own.
  - **An order of it meeting ours.** An order resting on it on the market a run trades, a TWAP's
    child or a stop order that triggers included, can trade with one of ours: a trade between two
    accounts of the user, which QFEX's client agreement bars (0148 item 6). The probe's caps claim
    no self-trade prevention (0148 item 6), and no read shows which account a fill traded with.
  - **A position it may hold.** A position can trade with no order from its holder: QFEX's margin
    and liquidations page has QFEX itself act on an account's positions once its equity falls
    below its maintenance margin.

## Decision

1. **The admission.** A run of the QFEX probe may proceed while the user has one or more
   subaccounts the configuration does not name ("an unnamed subaccount" below), provided the
   owner confirms items 2 to 4 for each of them before the run and makes item 5's steps after
   it. It covers every run kind: stage one and the liveness hold on either environment, as 0132
   item 7, 0143 and 0146 admit them, and the place stages on production (0151 item 1), a
   place-stage run's hold and a `--reconciled` run included. The named accounts are as 0144 item
   1 has them; with `QFEX_SUBACCOUNT_ID` unset, every subaccount of the user is unnamed. The
   report and the evidence never say whether an unnamed subaccount exists, or how many.
2. **Empty and idle, replacing 0144 item 2.** Here "the user" is the run's environment's provider
   user (0123), "QFEX's app" is QFEX's site for that environment (0132 item 7, 0143 item 4) or its
   app on a device, "an app session" is a session of either, and "a stop order" includes take-profit
   and stop-loss orders. Until item 4's window closes:
   - **Empty, from the check (item 3).** Each unnamed subaccount holds no position, and no open
     order, TWAP or stop order, on any market. Any collateral on it may stay: nothing here asks
     for funds to move.
   - **Idle, from "Stopped" (item 3).** No program or API client connects to it, a read-only one
     included; no app session acts on it but the owner's clearing before the check; and nothing
     the user or a client of the user moves into or out of it: no transfer to or from another
     account of the user, and no deposit or withdrawal, none left pending at "Stopped".
   - **The whole user, from "Stopped".** No client but the probe connects to any account of the
     user, named or not, and the owner opens app sessions only for the steps items 3 and 5 list.
3. **The owner's steps before each run,** in the run's environment (item 2), once any earlier
   run's window has closed, in this order. They and item 2 hold for every run, whether or not an
   unnamed subaccount exists; with none, item 2's first two bullets and item 5's look cover
   nothing.
   - **Stopped.** The owner lets any deposit, withdrawal or transfer pending into or out of an
     unnamed subaccount settle, then stops every client that may connect to any account of the
     user, named or not, a read-only one included, and anything that would start one again, and
     signs out of any app session left open on another device, or quits the app there, since
     every account of the user shares one login (Context). The window opens once this is done.
   - **Cleared.** In QFEX's app, the owner cancels every open order, TWAP and stop order on every
     account of the user, named and unnamed, and only once none rests on any account closes every
     position on every account, each close seen ended (filled, or cancelled if it rested) before
     the next is made. Revoking a key that reaches an unnamed subaccount is recommended here, and
     required only as "Checked" says, since no page says whether revoking a key ends a connection
     already open.
   - **Checked.** The owner checks in QFEX's app that every account of the user shows no position
     and no open order, TWAP or stop order on any market, and that nothing is pending into or out of
     an unnamed subaccount. Anything shown, but a position the app will not close (below), sends the
     owner back to "Stopped": for anything but a pending movement, a client may still be connected,
     so every key that reaches its account is revoked before "Cleared" again, the probe's own
     included, which a new key made as 0144's Consequences have it replaces. A position on any
     account of the user that the app will not close keeps every run from starting until it is gone,
     and the owner may abandon the window meanwhile (item 4); a record deciding otherwise says of it
     only that runs wait on the owner, naming no account and nothing it holds, and no ticket, epic,
     report, fixture or commit says more. "The check" below is the last one, and "Stopped", from
     which item 2 counts and the window opens, the last before it. The owner then signs out of that
     session, or quits the app, so that no connection of it stays open, and notes, in the owner's
     own notes, when it closed: "the check's time" below. What the app shows is the owner's reading;
     this record cannot vouch that it lists every kind of order.
   - **The wait.** The owner starts the run at least 60 s, 0128's declared window, after the
     check's time, so the clearing's traffic has left the window the probe's limiter declares; a
     longer wait lowers more the chance of a refusal the probe did not cause (QFEX's EMA, 0126).
4. **The window.** It opens once "Stopped" is done and closes once item 5's look is done. It holds
   the clearing, the check, the wait, the run and item 5's steps, and no other app session. A
   window the owner abandons before its run starts closes then. An invocation the probe refuses
   before anything connects is no run: the window stays open, and the owner may start the run
   again in it, the wait already met.
5. **After the run,** once the run's process has exited, which closes each connection whose path
   still reaches QFEX. One whose path was lost may stay open, and armed, at QFEX, which no run has
   measured, and no report tells a lost path from a server's close. So a run that arms (stage one
   with `--arm`, or the place stages) goes through a SOCKS5 proxy (`--socks5`) whose connections to
   QFEX leave from a host the owner controls, other than the probe's. After the run, once that host
   can reach QFEX, the owner stops the proxy there (for an SSH tunnel, whose SOCKS port is on the
   probe's host, the tunnel's session on the far host, not only its client) and starts it again,
   before the hand actions, so that no connection of the user is armed for them (0132 item 7, 0148
   item 9). After a run that armed with no such proxy, no hand action follows, and the window stays
   open, every unnamed subaccount empty and idle, until a record decides.
   - **Hand actions.** In app sessions acting on named accounts alone, each ended as "Checked" ends
     its session, the owner cancels by hand every open order, TWAP or stop order a named account
     shows, whatever the report calls it, then closes their positions, as "Cleared" does. Each named
     account was empty before the run with nothing else connected to it, so an order one shows open
     when the hand actions begin, after a place-stage run or the probe's read that follows one, is
     that run's, unless it is one the second falsifier names (below). No position is closed until
     every order the report asks to be cancelled, or counts resting, is seen ended in the app: in
     none of its lists of open orders, TWAPs and stop orders, and ended in its account's order
     history where that shows it. Where such an order was on the position's account and market, or
     the run wrote no report, the position is closed only once the probe's read, made after the
     cancels, shows no open order on that account (the position keeps the hold from opening, 0146
     item 3, but the read before it records each named account it reads, in turn, until one is not
     clean, so such positions on two accounts are closed one account at a time). The position is the
     owner's and its close the owner's choice (0148 items 5 and 9), but a position the owner keeps,
     or one the app will not close (a residual the probe's flatten leaves below the minimum, 0148
     item 5, may be one), keeps the window open, so every unnamed subaccount stays empty and idle
     until it is gone or a record decides. Meanwhile app sessions only view that position or close
     it, and no stop order guards it.
   - **The probe's read.** After every place-stage run, any run that wrote no report, and any whose
     hand actions cancelled or closed anything, once the hand actions' cancels are seen ended and at
     least 60 s after the last app session since the run closed (a time noted for this wait alone:
     the check's time stays item 3's, and the look counts from it), the owner makes one run that
     only holds (`--hold-secs 5`, with neither `--arm` nor `--place-stages`) on the configuration of
     the run it follows, so that it reads the same named accounts. The window's "Stopped" holds for
     it, and the hand actions stand for its "Cleared" and "Checked". Unless both its reads, before
     and after the hold, show every named account flat with no open order (0146 item 3), the owner
     goes back to the hand actions and makes it again; a hold that fails otherwise after clean reads
     does not matter here. While the app shows nothing more to cancel or close and a read still
     shows an order or a position, the window stays open, every unnamed subaccount empty and idle,
     until a read is clean or a record decides. The read is no run for the hand actions or the
     falsifiers: what it shows is judged as the run before it left it.
   - **The look.** Once every named account shows empty and the probe's read, where made, is
     clean, before any client stopped for the window starts again and before the next run's
     "Stopped", the owner looks in QFEX's app at each unnamed subaccount's history since the
     check's time. It must show no order, TWAP or stop order placed, triggered or cancelled, no
     trade, no position, and no transfer, deposit or withdrawal, as far as the app shows that
     history; the look sees a movement of funds only where the app shows one, and idleness, not
     the look, is what keeps them out. A credit or debit QFEX itself makes, such as a fee or a
     rebate, is none of these. What the owner notes stays in the owner's own notes, on no ticket,
     epic, record or commit. The window then closes.
   - **If anything shows this record wrong** (below), found by the hand actions, the look, QFEX or
     a ticket's work, no further run of the probe is made until a record decides, but the probe's
     read is still made so that the look and the window's close follow. Of what was found, that
     record, and any ticket, epic, report, fixture or commit, says only that a falsifier of this
     record was seen, naming neither which one nor the item, run or account it came from; and no
     capture, report or evidence of the run it was found in is committed until that record decides
     what of it may be, the owner, who reads every file first (0148 item 10), holding it back.
6. **How it is declared.** For a place-stage run, typing `--sole-trader` declares it: where 0148
   item 7 has the flag declare "no other process, Java or Rust, trades any account of the user",
   it now declares items 2 to 4, whose condition on the whole user includes that. The look comes
   after the run and is not declared. Stage one and a run that only holds take no flag for it, as
   0144 item 2's confirmation took none (0144's and 0143's Alternatives).
7. **What the probe does, unchanged.** It never reads, arms, places or cancels on an unnamed
   subaccount, and sends no `GET /user/subaccounts` (0144 item 1). Its reads before and after each
   session, `stage_two::no_other_order`, the drop verdict, the hand actions it reports and the
   `--reconciled` reads cover the named accounts alone. No logic changes, only what the probe says.
8. **What the report, the evidence and the docs say.**
   - **Every run.** The accounts section says that the accounts came from the configuration and no
     listing was sent (0144 item 3), that the probe never reads, arms or places on a subaccount the
     configuration does not name, and that any such subaccount is admitted only on items 2 to 5,
     which the probe cannot check and states as conditions of the run, not as something that
     happened (as 0144 item 2 has it); what the reads show covers the named accounts alone. The
     evidence's `accounts.note` says the same; `others_checked` stays false, and no evidence field
     is added. Where the report hands a provider refusal to FBC-s5ox for 0135 item 2's verdict, it
     says that the run's session journals are every journal of the user's sessions only by item 2,
     and that the probe's read sockets and the hold are journaled nowhere, so where either charged
     traffic in that window the verdict 0135 item 2 asks for is "not determinable".
   - **A run that holds, and stage one.** The hold's two conditions (0146 item 3) are now items 2 to
     5 and, in place of 0146 item 3's assertion, that nothing but the probe connected to or traded
     on any account of the user from the first read to the last. Stage one's "not checked" line
     names items 2 to 5, in place of whether the user has such a subaccount.
   - **A place-stage run.** Its "not checked" lines and declarations section name `--sole-trader`
     as item 6 reads it, given and unchecked, and item 5's steps, which follow the run; its "not
     checked" lines and its answers to 0132's list also say that no read shows which account a
     fill of ours traded with, so the probe cannot show that none traded with an unnamed one.
   - **The docs.** `--help`, the `--sole-trader` refusal, the examples' README, the crate doc of
     `crates/fbc-examples/src/lib.rs` and `AGENTS.md`'s Layout entry for the probe say, citing 0159,
     that each unnamed subaccount must be empty and idle through the window and what the owner does
     before and after a run, where they now state 0144 item 2 or say the probe reads every account
     of the user; `--help` and the refusal give item 6's reading of the flag, and the README's
     commands for stage one with `--arm` and for the place stages give `--socks5` as item 5 has it,
     not as optional.
9. **What this admits, and what it does not.** Nothing trades on an unnamed subaccount during a
   run, so this record is not the cross-account evidence that 0132 item 4's sentence ending "needs
   that evidence first" asks for before QFEX is admitted for more than one account of a user. It
   admits no second process writing for the user beside the probe (0123), and it is not
   FBC-cnyh's admission (0117).
10. **Earlier records, as they now read.**
    - **The rule.** Each statement that every account of the user, or every other account, holds
      no open order and a flat position, or that an order is placed against no order of any
      account of the user, reads: for a named account, by the probe's reads; for an unnamed
      subaccount, by the owner's check and item 2, never by a read. But 0132's Consequences'
      question, "whether every other account of the user still holds no open order and a flat
      position at item 7's checks", is answered as 0144 item 3 has it, for the named accounts
      only: of an unnamed subaccount the report says that the probe shows nothing (item 8). Each
      "owner's confirmation" resting on 0144 item 2 (0144 item 5, its Consequences and its
      falsifiers) reads as items 2 to 5 here. Only the readings below need more.
    - **0144.** Its title's "the owner confirming before each run that no other subaccount
      exists" and its Context's "the owner confirms in QFEX's app that the user has no other
      subaccount (FBC-5ph8)" are the choice of 2026-11-12, which item 2 here replaces. Item 6's
      "A flag recording the owner's confirmation", which 0148 item 11 counted settled, is for the
      place stages `--sole-trader` as item 6 here reads it; its Alternative "A required flag
      recording the owner's confirmation ... not taken" stands for stage one and the hold, and its
      reason, that a flag shows only that it was typed, holds for `--sole-trader` too. Its first
      falsifier reads as written for a run under this record, since an unnamed subaccount holds
      nothing from its check on; for runs made before this record, as item 11's question.
    - **0132 item 7.** "One arm at a time" holds for the probe's own connections by construction,
      one session at a time, and for every other connection of the user by item 2, under which none
      connects. Its hand cancel, "the one cancel outside fbc-oms, and the one action on the account
      through QFEX's site, that this record allows", which 0148 item
      11 widened to 0148 item 9's close, now admits also item 3's clearing and item 5's hand
      actions; its "on QFEX's pre-production site", 0143 item 4's "on QFEX's production site" and
      0148 item 9's "production's site" read as QFEX's app for the run's environment (item 2). Its
      "The probe reads it as gone before anything else runs" is item 5's read, before the look and
      before any client stopped for the window starts again. `--reconciled`'s values (0151 item 6)
      name item 5's hand cancels and closes after the run that stopped, never item 3's clearing.
    - **0143.** Its Alternative that takes no acknowledgement flag rests on 0132 item 2's condition
      ruling out "an order another client places between those reads and the arm". Under item 2
      no other client connects to a named account through the window, so that case does not
      arise. That bar, a read-only client included, is new for every run kind.
    - **0146.** Item 3's "The owner confirms before the run that the user has no subaccount the
      configuration leaves out (0144 item 2)" and "The owner also asserts that nothing trades on
      any account of the user from the first read to the last" become item 8's two conditions.
      Item 6's "A production hold's report goes in `fixtures/qfex/exec-recorded/hold-production/`"
      and item 8's "The result settles FBC-39ks's step 2 or step 3" are for holds made to measure
      liveness: item 5's read measures none and settles nothing, its report stays with the owner,
      uncommitted, and `hold-production/` stays as committed (item 11).
    - **0148 and 0151.** 0148 item 6's "the owner's confirmations (0144 item 2, 0146 item 3)", on
      which it rests the other accounts, and 0151 item 1's "0148 item 6 rests the other accounts on
      the named accounts' reads", read with items 2 to 5 here, which leave no order of an unnamed
      subaccount to meet ours, and `--sole-trader` as item 6 reads it. 0148 item 1's "a minimal
      balance on the accounts", like 0143 item 1's, is the named accounts'. 0148 item 9's hand
      close "while no connection is armed" means no connection of the user (item 5); the owner
      still "may close a position a run left", but the window waits on a position kept. Its "the
      report names it" holds for the hand actions the report asks for; any other cancel item 5
      makes is the owner's own step, which no report names. 0148 item 10's "the owner's
      confirmations as unchecked" are items 2 to 4, `--sole-trader` and item 5, and its item 11's
      "0144 item 6 ... settled here" reads as 0144 item 6 does above. The "accounts not named" that
      0148's "Not decided" and 0151's "What stays open" leave open are decided here for the probe's
      runs.
    - **0123 and 0135 item 2.** 0123's "For v1, one process owns private traffic for each QFEX
      provider user": through each run's window, for the probe's runs alone, the owner's word stands
      in for 0123's external owner lease, item 2 and, in a place-stage run, `--sole-trader`, which
      the probe cannot check (item 8). FBC-s5ox's within-budget verdict, "read from every journal of
      the user's sessions in that window (one owner process per user, 0123)" (0135 item 2), reads as
      item 8 says. For a refusal QFEX traces to other traffic, FBC-s5ox commits the frame and its
      replay test as 0135 item 2 says, but only as item 5's last bullet allows, writes its verdict
      "not determinable", a journal of the user's sessions then missing, and says no more of its
      cause, so its judgment against 0123:56-59 reopens nothing.
11. **The committed production captures.** FBC-291a's stage one
    (`fixtures/qfex/exec-recorded/arm-production/`) states 0144 item 2's condition as what the
    owner must confirm, and FBC-sbbl's two holds (`fixtures/qfex/exec-recorded/hold-production/`,
    its README included) as what the owner confirmed. They stay as committed: each says what was
    asked or confirmed then, and this item says how it reads.
    - **How they read.** Their results stand for what they measured on our connections. The `ack`
      FBC-291a captured on each account is our arm's only if nothing armed on an unnamed
      subaccount then (0132 items 2 and 7); the decoding 0143 item 4 admits on that capture, and
      0147's and 0148's Context, stand as written, resting on the echo's shape and on 0132 item
      4's drop test, run under item 2. FBC-sbbl's pings and closes are QFEX's on our connection.
    - **The owner's private answer.** Before the pull request carrying this record is opened, the
      owner reads each unnamed subaccount's order history over FBC-291a's run, from the start its
      report gives (UTC) to its last session's end as the run's journal, which the owner keeps
      (0146's Context), times it, and over each of FBC-sbbl's holds, from the start its report
      gives to that start plus the end it times from the connection's opening; each span is widened
      by a minute either side, and a hold's end by a minute more for the reads before its
      connection opened. The owner then states in private, in no ticket, epic, record or commit,
      only whether any order on it was cancelled in those spans other than by a client connected to
      it, the owner or a liquidation, or that what the owner can read cannot tell. A yes is 0144's
      first falsifier, seen late (0146 item 7 for a hold): this record is then not proposed, and
      what follows is the owner's to decide in private, named in no ticket, epic, record or commit.
      An answer that cannot tell leaves cancel-on-disconnect's reach to other accounts unmeasured,
      as 0132 item 4 has it. This record is proposed only after the answer.

## What the owner decides

In the main session's chat:

- 2026-11-27: asked whether the QFEX user has a subaccount besides those the configuration names,
  the owner answered "There's another", and, asked how a run should handle it, "Draft the record":
  a record that admits it on the owner's own confirmation.
- 2026-11-28: asked whether this record should require the other subaccount to be empty and idle
  for the run, the owner answered "Yes, empty and idle", accepting the steps shown, in which the
  owner, before the run, stops any client that may connect to it, cancels everything on it,
  closes every position on it and checks it is empty; during, leaves it untouched until every
  order and position of ours the run left is gone; and after, looks at it once, and only then
  lets any client start on it again. This settles that an unnamed subaccount holds nothing on any
  market, alike in each run kind item 1 admits (items 2 and 3), and the look (item 5).
- 2026-11-28, after that: on the owner's further word, empty asks for no position and nothing
  resting, and for no transfer of funds; any collateral may stay (item 2).

Approving this text (0149) approves items 1 to 11 as written and also takes, beyond these answers,
what the steps shown did not name: item 2's condition on the whole user; item 3's clearing of every
account of the user, named ones included, its revoking of keys, the probe's then replaced, and its
wait; item 5's proxy for a run that arms, restarted after it, and its read by a run that only holds;
and item 11's reading before this record was proposed. It takes three choices too:

- **The declaration (item 6):** `--sole-trader` for the place stages, already required there and
  worded as any account of the user (0148 item 7), and no flag for stage one or a run that only
  holds; the flag then carries more than its name says, and those runs record nothing of the
  confirmation (Alternatives).
- **Which runs (item 1):** every run kind, since all rest on 0144 item 2 (0146 item 3, 0148 item
  6) and share the report's accounts section, and a place-stage run may hold first; items 3 to 5
  then come with every run (Alternatives).
- **How many (item 1):** any number, each confirmed alike, the report naming no count
  (Alternatives).

## Alternatives

- **A view-only key with which the probe reads each unnamed subaccount:** declined by the owner
  for now. It would also need code, since every named account gets the place stages (0148 item 1,
  0151 item 5), and FBC-yepi keeps the place stages' accounts as they are.
- **Closing the subaccount:** not chosen by the owner. **Moving any collateral out too:** not
  taken (2026-11-28); collateral with no position and no order resting reaches a run in none of
  the Context's ways. **Positions admitted on an unnamed subaccount:** not taken (2026-11-28): a
  position can trade with no order of its holder (Context).
- **Naming the subaccount in the configuration:** rejected. The drop test and stages two and three
  would run on it (0148 item 1), which would need a key that executes orders on it.
- **No look after the run:** not taken (2026-11-28). It is the only way this record's first
  falsifier, or 0144's, can be seen for a run under this record.
- **The owner's sight of an order ended in the app, in place of item 5's read:** not taken. It
  would replace 0132 item 7's "The probe reads it as gone before anything else runs", and this
  record cannot vouch for what the app lists (item 3).
- **A run that arms with no proxy, the window held open until QFEX closes a connection whose path
  was lost:** not taken. No run measures when QFEX closes one, so the window would have no end.
- **No flag, `--sole-trader` keeping 0148 item 7's words, or a new required flag for every run
  kind (item 6):** not taken. With none, nothing typed records the confirmation in any run; a new
  one, which 0143 declined for stage one and 0144 did not take, shows only that it was typed.
- **The place stages alone, `--hold-secs` refused with `--place-stages` (item 1):** not taken. It
  needs a refusal in `probe_args.rs`, stops every stage-one run and hold while an unnamed
  subaccount exists, and leaves item 5's read unmade.
- **Exactly one unnamed subaccount (item 1):** not taken; a second would need a new record before
  any run.

## Consequences

- **The owner's part.** Items 3 to 6; the examples' README sets them out as the owner's steps
  before and after every run (FBC-yepi).
- **The cost.** Every position on every account of the user is closed before each run, with its fees
  and spread; any collateral stays. Every client of every account of the user, a read-only one
  included, stays stopped, and QFEX's app is opened only for items 3 and 5's steps, from "Stopped"
  to the look, and for as long as a position the run left is kept or cannot be closed, or a read
  stays unclean, the latter two until a record decides (item 5). A key "Checked" revokes, the
  probe's included, is replaced (item 3), and a run that arms goes through a SOCKS5 proxy, restarted
  after it (item 5).
- **The code and the docs (FBC-yepi).** Text only, no logic, in the probe's `report.rs`,
  `hold.rs`, `taker.rs`, `answers.rs`, `refusals.rs`, `market.rs`, `places.rs`, `probe_args.rs`,
  `main.rs` and `stage.rs`, and in the docs item 8 names.
  `crates/fbc-examples/src/auth_qfex.rs`, a review path, does not change, and nor do the committed
  captures (item 11).
- **The tickets.** Once this record is on main, FBC-9sk2's description and acceptance criteria cite
  this record's condition in place of "after confirming that no other subaccount exists", which
  its description cites to 0144. No other open ticket states 0144 item 2's condition.
- **The proof.** In `crates/fbc-examples/tests/qfex_preprod_probe.rs` and the files it declares by
  path, against the QFEX-shaped stub: a stage-one run, a run that only holds and a place-stage run
  each state items 2 to 5 in their report and evidence, the place-stage run `--sole-trader` as
  item 6 reads it, a run meeting a provider refusal item 8's rate-evidence text, and none holds
  0144 item 2's text; the probe's source and the docs item 8 names say the same.
- **Not decided.** Reading an unnamed subaccount; running beside an unnamed subaccount that is not
  empty and idle, by the probe or by a consumer (0123, 0132 item 4); the place stages on
  pre-production (0151 item 1); FBC-cnyh's admission (0117); the resync's flip (0132 item 5).

## What would show this was wrong

- On the owner's look, an unnamed subaccount shows, since the check's time, an order, TWAP or stop
  order placed, triggered or cancelled, a trade, a position, or a transfer, deposit or withdrawal.
- When the hand actions begin (item 5), a named account shows open an order that no run of the
  window can have placed: a TWAP, a stop order, one of a market, kind, side or size as placed that
  the window's place-stage run never places (post-only GTC orders on `--side` and limit IOCs, all on
  `--symbol` at the minimum size, 0148 item 4), or any order in a window whose run had no place
  stage.
- A fill of ours that QFEX shows or reports was against another account of the user.
- A cancel of an order of ours that QFEX traces to a connection of an earlier run.
- A provider rate refusal that QFEX traces to traffic other than the probe's and that of the
  owner's app sessions items 3 and 5 list, item 2 having been confirmed.
- A `StrayOrder` stop (0151 item 13) traced to an unnamed subaccount's order.
