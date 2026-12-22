# 0190 — Monaco's order entry reads each fill once and an unlisted order by its id, runs on testnet alone, and a venue's hold counts toward the dead-man margin, amending 0182 and 0025

Status: accepted
Date: 2026-12-22

## Context

FBC-rpu3 gives Monaco's order entry its private stream, its resync and its codec. Records 0180 to 0182
and 0184 settled what is sent and how the account signs in. What Monaco sends back left these to decide,
each from its pages (https://docs.0xmonaco.com/reference/details/ws-account.md,
https://docs.0xmonaco.com/reference/websockets.md,
https://docs.0xmonaco.com/developers/market-maker-runbook.md and its OpenAPI document):

- A taker's one event can cover several trades. It gives the first trade's id and price with the summed
  size and fee. Trade history lists each trade. Counting both counts the fills twice, and counting the
  event alone gives a wrong price.
- An order missing from the open orders is no proof that it ended, since reads lag by a time no page
  bounds. An order can end while the stream is down, and nothing is replayed after a reconnect. So
  nothing Monaco sends by itself would ever end it here. The same lag lets a list read just after a
  reconnect still show an order, or a position, that ended just before it, or lack a late trade.
- A cancel of an order that has already ended, and of one Monaco has not stored yet, are both answered a
  plain 400.
- Monaco holds an order that is not post-only for a time before it matches it: 50 ms today, up to 100 ms
  by deployment. The dead-man timer cancels what rests. So an order held as the timer fires comes to rest
  after it, with nothing left to cancel it. 0182 item 5 counts only the request's own timeout against the
  margin.
- The sign-in builds each round at a zero-length timer, where it has an `EncodeCtx` (0184). The
  conformance kit's bootstrap (0025) dropped every timer, so no setup could sign such a codec in.

## Decision

1. **Where it runs.** `monaco.exec.mode` set to `orders` turns order entry on, and nothing else does. It
   is refused, naming the key, unless the REST and WebSocket origins are each Monaco's testnet host or a
   loopback host. That holds until FBC-u93h's run on testnet has measured what the capabilities assume. A
   configuration without the key is market data alone, and reads no other key of order entry.
2. **One session an epoch.** The socket is reported authenticated once `orders`, `positions` and `account`
   have each had a snapshot, or Monaco's word that it cannot read one. When Monaco refuses the session, or
   a sign-in replaces it, the codec asks for a reconnect. A sign-in that will not pass by itself does the
   same, since the next opening starts a new one, and the runtime paces those.
3. **Each trade once.** An event of one trade is that trade, reported live. An event of several updates
   the order alone, and its trades are read from the trade history by the order's id. So are any trades an
   order states filled that no event gave. Each trade is reported under Monaco's trade id, at its own
   price and fee; one read is reported as replayed, at the time Monaco matched it. A trade between two of
   our own orders is one id, so it is one fill, and it settles what both orders owe. Monaco lists what a
   replacement filled before under the order it replaced, and only the replacement's placement event says
   how much. So an order whose placement event was not heard, whose trades still fall short in a read made
   the snapshot lag bound after the first, is taken to have carried the rest over.
4. **The resync.** An epoch's first reads the open orders, the open positions and the trade history back
   to a minute before the last known fill, page by page. One asked later reads the orders and the positions.
   A list that fills its one page of 1,000, or states a longer total than it gives, is refused rather than
   read as whole. The snapshot stays declared untrustworthy, so it seeds no position (0094) until FBC-u93h.
   The declared snapshot lag bound after the epoch's first resync, the codec reads the same three lists
   once more. This second look reports no resync: each order it lists is an order update, a trade not yet
   reported is a replayed fill, and a position it changes is a position. One that fails is made again after
   `monaco.recheck_wait` and ends no epoch. It runs beside a resync the consumer asks for and never waits
   for one, since the session may never write that one's reads (0171 item 2). One asked before the look and
   answered after it changes no position, since it may be from before the stream was live.
5. **An order in doubt is read by its id.** That is each order held open that a snapshot leaves out, each
   whose cancel Monaco refused other than for its rate, and each not held that a reading after the epoch's
   first lists, or that a read by its id or the consumer's own query finds open. Its row is pushed as an
   order update. A row that says it ended ends it. One that says it rests leaves it resting, and it is read again until a read
   made at least the declared snapshot lag bound after the first says the same. No row, or a failed read,
   proves nothing and is read again. These reads go one at a time, and what one leaves unsettled waits
   `monaco.recheck_wait`, the consumer's number, with no default.
6. **Positions and balance.** A closed position is flat, whatever size it states. A market's position is
   the sum of its positions there, one for each margin account and mode. A reading that leaves a position
   out closes it, unless the stream stated it on this connection. One stated ended is never opened again.
   On a connection whose stream could give no positions snapshot, none is reported until the resync has
   read them. A balance is reported while the
   account has one margin account and its markets settle in one asset; otherwise none is.
7. **What the journal keeps.** The margin account's, risk bucket's, position's and delegation's ids and a
   refusal's message stay in clear, as Paradex's account id does (0028). They are ids, not credentials.
   What answers `Authenticate` keeps its type and code alone (0184).
8. **A venue's hold counts toward the dead-man margin, amending 0182 item 5.** Behind a dead-man timer a
   place, a batch or an amend is `NotSent(Unencodable)` when its own request's timeout and the venue's
   declared `speed_bump.delay` together are longer than the margin. A place or a batch that is post-only
   throughout is exempt where the hold is declared for takers alone. An amend does not say whether its
   order is, so it never is. This is in the runtime, for every venue that declares both.
9. **The kit's bootstrap fires zero-length timers, amending 0025.** After the opening and after each reply
   it fires each such timer the codec asked for, at the suite's encode time, before the next reply. A
   longer timer is dropped as before. A codec that never stops asking for them fails the check.

## Alternatives

- **Read every fill from the trade history.** One path instead of two. But each maker fill would then wait
  for a REST read, by a time Monaco does not bound.
- **Report a several-trade event as one fill at its average price.** The size and fee would be right, but
  the average is rounded, the fill would carry the first trade's id, and the resync would read each of
  the others again as new.
- **End an order the snapshot leaves out, once the lag bound has passed.** No page bounds the lag, and an
  order wrongly ended is one that rests with nobody to cancel it.
- **Leave such an order to fbc-oms's Unknown ladder (0109).** It resolves by a trustworthy snapshot, and
  Monaco's is not one.
- **Refuse every order that is not post-only behind the timer.** Exit could then not cross.
- **Add the hold to the margin the consumer states.** A wrong setting would be hidden instead of refused.
- **Allow production with a warning.** The capabilities are read from pages and measured by nobody.

## Consequences

- A several-trade fill reaches the consumer one REST read after its event. Until then the order's update
  has already raised its filled count, so the caps count it (0005).
- The last known fill advances only at a resync that reads the history. A long epoch is followed by a
  longer walk at the next connection, and one longer than the consumer's `ResyncDeadline` allows would end
  each epoch in turn.
- A trade between two of our own orders is listed under its maker's order alone. Monaco's self-trade
  prevention makes one impossible unless the wallet's default is `SKIP`, which this account must not use:
  one trade id is one fill, so the inventory would count the maker's side alone and be wrong by the
  trade's size. The taker's order would then be read again every `monaco.recheck_wait` until the next
  connection's history showed the trade.
- For the snapshot lag bound after a reconnect, an order or a position that ended just before it may still
  be shown open. The caps count such an order as resting, which is the safe side.
- A trade written to the history more than the lag bound after it happened, and that no event gave, is found
  only at the next connection.
- A position being liquidated may be missing from a resync, which lists those Monaco calls `OPEN`: its page
  does not say whether that includes one in `LIQUIDATING`. The stream states those.
- One row of the lists that cannot be read fails the resync, so it fails each epoch's until the row is gone
  from the part read. That stops trading rather than trade on a list known to be short.
- The dead-man margin on Monaco must be at least the REST timeout plus 100 ms, or only refusals follow.
  Each place comes back `NotSent(Unencodable)`, which no counter of the session's shows.
- With more than one margin account no balance is reported. The consumer sees none rather than a wrong one.
- Test Connection is not offered: FBC-ttnx carries it.

## What would show this was wrong

- A fill counted twice, or a position that differs from Monaco's once every read has settled.
- An order of ours resting on Monaco that the codec reported ended, or one that ended on Monaco and stays
  open here after several reads.
- An order found resting after its market's timer fired, sent within the margin this record states.
- Several-trade fills common enough that reading them uses up the read budget.
