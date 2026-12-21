# 0186 — Every venue decoder is a tolerant reader: a member it does not read is passed over and named once, refusing only a member that may list open orders or positions beside a whole list, amending 0132, 0134, 0146, 0179 and 0185

Status: accepted
Date: 2026-12-21

## Context

- FBC-t7rd. On 2026-12-20 QFEX production added a `timestamp` member to its `get_user_orders`
  answer. QFEX's codec refused any member no page documented, so every resync failed and the
  owner's live account stopped trading for hours; 0185 let that one member through. The owner
  asked (2026-12-21) that no venue stop working when an exchange adds a data element to a REST
  or WebSocket JSON object, and that the rule be written where agents will find it.
- A survey of every venue crate's `src/`: no decoder uses serde's `deny_unknown_fields`, and
  Paradex, Binance USD-M, Hibachi and Monaco read the members they need from a parsed value,
  passing over the rest. The refusals of an added member were all QFEX's: the private REST reads'
  top-level members (`account_reads::documented`, behind `GET /user/positions`,
  `GET /user/subaccounts` and `GET /user/historic-orders`), the orders' page and the members
  beside it (`page_rows`), the members beside a trades page, the channel and balance replies and
  the observed authentication reply (each read only as a frame's one member), the `RATE_LIMITED`
  order hold (likewise), and any frame naming none of the private-state envelopes, which ended
  the epoch as a decode error even when it said nothing about an order.
- fbc-live's `Link::on_decode_error` notes every decode error as a problem that ends the
  consumer's trading, so on order entry each of those refusals stops quoting.
- 0132, 0134, 0146, 0179 and 0185 read QFEX's answers exactly, to the member, so that a page
  carrying a kind of open order the reader did not know (`stop_orders`) is never taken as whole.
  That reason stands; refusing every other added member does not follow from it.

## Decision

1. **A member a decoder does not read is passed over**, at every depth, on every venue, on REST
   answers and on socket frames alike. An answer or frame is refused only when a member it reads
   is missing, repeated or not as documented, or as item 3 says.
2. **Each such member is named once where a decoder checks an answer's or a frame's members**
   (the places that used to refuse one: an envelope's or a page's members, a reply's, a REST
   read's top level, a frame of a kind the codec does not read). A member added inside a row or
   payload, which no venue ever refused, is passed over unnamed: naming those would mean listing
   each decoder's members by hand, and the outer checks show the owner that a venue's answers
   changed. A member is named at the `log` facade's WARN level, with where it was found,
   once per place and name in the process (at most 256 names); never its value, and its name only
   when it is 1 to 40 lowercase letters, digits and underscores, as venues write members, since a
   member named by an id could otherwise reach a log. Logging changes nothing a codec decodes, so
   decoder replay is unchanged.
3. **The one exception: a whole list.** Beside an answer read as the account's whole list of
   open orders or positions (QFEX's `get_user_orders` page and `GET /user/positions`), an unread
   member that is an array holding at least one item may list ones the reader would miss, and
   refuses the answer as before. An empty array, an object, a string, a number, a literal or null
   there is passed over, so a `stop_orders` member listing nothing no longer stops a resync.
4. **A frame of a kind the codec does not read** (QFEX: naming none of its private-state
   envelopes, no err, ack, channel reply or balance) is passed over, counted
   (`QfexExecCounts::unknown_frames`) and its members named once, with the epoch open, when no
   member at any depth is named `order_id`, `client_order_id`, `trade_id`, `fill_id`,
   `position`, `positions`, `orders`, `quantity_remaining`, `err`, `ack`, `error`, `errors`,
   `error_code`, `incoming_message`, `request_id` or `status`. One naming any of them may report
   or refuse something the codec must not miss, and stays a decode error that ends the epoch. The
   names are read from the bytes the journal keeps, as the codec reads every frame (0134 item 5),
   so live and replay agree.
5. **Replies read as a frame's one member** take added members too: QFEX's `subscribed` and
   `unsubscribed` replies, its balance subscription's, its `{"authenticated":true}` reply and its
   `RATE_LIMITED` order hold, each so long as no private-state envelope (nor, for the
   authentication, an `err`) sits beside it.
6. **Out of this record**, each for a ticket of its own: an unknown value of a member that is
   read (a new order status, side or market status), which every venue still refuses; Paradex's
   JSON text frame with neither `id` nor `error`, Binance USD-M's and Hibachi's frames of an
   unknown stream or topic, which are decode errors (counted only on market data); QFEX's arm
   echo (`echo::arm_echo`), which must stay exact because it decides what the journal keeps in
   clear (0134); and frames the journal keeps whole.
7. **The rule for new code.** A decoder, a test or a record written from now on never refuses a
   member only because no page documents it. AGENTS.md's design rules carry this.

## Alternatives

- Keep reading exactly and add each member as a venue adds it, as 0185 did: every addition stops
  trading until a release ships, and the owner learns of it from a halted market.
- Pass over every added member, whole lists included: a new kind of open order listed beside the
  page would be missed, and a resync would report an account as holding less than it does.
- Pass over every frame of a kind the codec does not read: a new order or fill frame would be
  missed silently, its order's state wrong until the next resync.

## Consequences

- A venue adding a member no longer stops a market; the owner sees a WARN line naming it, if the
  consumer installs a logger, and can decide whether fbc should read it.
- fbc-venue-qfex takes `log` (the facade, already pinned for the workspace, 0079) as a normal
  dependency.
- The tests that held QFEX's exact reading now hold the tolerant one, with the whole-list
  exception and a new frame naming an order still refused.

## What would show this was wrong

A venue adding a member that changes what a member we read means (a quantity's unit, a side's
sense) with no other sign, so that passing it over traded on a misreading; or a new frame kind
carrying order state under names item 4 does not list.
