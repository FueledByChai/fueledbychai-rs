# QFEX production: an order's trades read by its order id (decision 0164 item 11)

Recorded on 2026-12-03 on QFEX production, under the probe mode `production_probe`. The
owner-run program `qfex_preprod_probe` (crates/fbc-examples) ran FBC-cz6w's step with
`--production --trades-by-order 20` and no `--arm`, `--place-stages` or `--hold-secs` (FBC-0hkx).

On each named account in turn, the primary and the subaccount, the step opened one trade socket.
That socket sent its authentication and then `get_user_trades` pages alone. It never armed,
subscribed, placed or cancelled, so it made no fill. Each page asked by order id is decision 0164
item 5's request, `{"type":"get_user_trades","params":{"limit":L,"offset":O,"order_id":"V"}}`,
with no `start_ts` and no `end_ts`, written by the adapter's `user_trades_by_order_body`. On each
account the step:

1. read the account's whole trade history from `start_ts` 0 at a page size of 1000, keeping the
   first 20 orders it named;
2. asked each kept order's trades by its order id, at a page size of 1000 and again at 1, each to
   a short page;
3. asked one page for an order id the run made and never placed, which no row of the history
   named.

Both named accounts were read before the step and again after it. Each time they were flat, with
no open order on a `get_user_orders` page and none counted by REST.

These are recorded results, not synthetic ones, so this directory carries no `SYNTHETIC` marker.
`report.md` and `evidence.json` are the probe's, word for word, apart from the blanking below; this
README is an agent's (FBC-0hkx). No frame is committed, since the step journals none, and the
run's journal stays with the owner. No file holds an order id, a trade id, a client id, a price, a
size or an amount: the step kept every id in memory for the run alone. The owner was given all
three files to read before they were committed (decision 0143 item 4). Asked "Have you read
FBC-0hkx's three fixture files?", the owner answered "Read them, commit" (FBC-0hkx).

## What was blanked

Asked how to commit the files, the owner chose "Blank the history counts". So each size of the
accounts' history the run wrote is replaced by the word `blanked`, in both files:

- each read's position rows (`reads[].position_rows`, the accounts table's "position rows");
- on each account, the whole read's pages, rows, distinct orders named, orders past
  `--trades-by-order` and the most rows one of its pages gave (`whole_read.pages`, `rows`,
  `orders_named`, `orders_past_max`, `most_rows`, and `whole_read.envelopes.*.pages`);
- on each account, the pages written (`frames_sent.whole_read_pages`, `by_order_pages`) and the
  pages asked by order id in each envelope (`envelopes.*.pages`).

Nothing else was changed. What the blanking hides is less than that list:

- On the subaccount it hides nothing. Its history named fewer orders than the 20 the run kept,
  so the run kept and asked every one, and item 11's own counts below give every blanked size of
  that account but its position rows. Told so, the owner chose to keep those counts and say this.
  The subaccount's trades are consistent with the probe's own place-stage fills, already in
  `places-production/`.
- On both accounts the pages asked by order id follow from item 11's counts by arithmetic: one
  page at 1000 and one more than its rows at 1 for each order asked, and one for the id never
  placed.
- So the blanking hides the primary's whole-read sizes and every account's position rows.

## What decision 0164 item 11 asks, and what the run showed

| Item 11 asks | primary | subaccount |
| --- | --- | --- |
| Rows on a page asked by `order_id` naming another order | 0, and 0 naming no order | 0, and 0 naming no order |
| Orders asked by `order_id` whose trade ids equal those the whole read listed, at a page size of 1000 | 20 of 20 asked; 0 differing, 0 rows missing, 0 rows extra | 2 of 2 asked; 0 differing, 0 rows missing, 0 rows extra |
| At a page size of 1, orders asked by `order_id` that the whole read listed with two or more rows, and on how many each next offset gave a new row | 2 such orders; a new row at each next offset on 2; 0 repeated; 0 skipped | none: no order asked had two or more rows |
| An order id never placed | an empty page | an empty page |
| The envelope of the pages asked by `order_id` | `user_trades_response` on every page, 0 with a whole `count` | `user_trades_response` on every page, 0 with a whole `count` |
| The most rows one page asked by `order_id` gave, beside the `limit` asked | 1 at a limit of 1; 2 at a limit of 1000 | 1 at a limit of 1; 1 at a limit of 1000 |

On both accounts:

- the whole read was whole, ending at a short page;
- every kept order was asked, and every read by order id ended at a short page;
- no write was left unfinished, no error came, and no provider rate refusal was counted.

The run kept at most 20 of the orders an account's history named: 20 on the primary and 2 on the
subaccount.

## What the run shows

On both named accounts, every page asked by `order_id` listed only that order's trades, and gave
the same trade ids the whole read listed for every order asked. An id never placed gave an empty
page.

The offset was shown on the primary alone, on the 2 orders asked that the whole read listed with
two trades: at a page size of 1, offset 1 gave each one's second trade. No order the run asked had
more than two trades, so no offset beyond 1 was read. The subaccount had no order asked with two
or more trades, so it shows no offset.

Whether this admits item 5's read on production, with the offset shown on one account alone, is
for FBC-cnyh's record to say (decision 0164 item 11).

## Not measured

- How long QFEX's history takes to list a fill after its `fill_response` (decision 0164 item 12),
  since the step places nothing.
- An order placed or filled while the step read, and the orders past the 20 the run kept.
- Paging past offset 0 at the page size of 1000, since every order asked fit on one page, and
  any offset beyond 1 at a page size of 1.
- A page cut below its `limit` before an order's last row, which would read as a short page. The
  most rows one page asked by `order_id` gave are stated beside each `limit` (above).
- Likewise, the whole read counts as whole at its first short page, so a page cut below its
  `limit` before the history's end would read as that end. The report gives the most rows one of
  its pages gave to judge that, and that size is among the blanked members.

## Conditions the probe cannot check

The run rests on conditions the probe cannot check. `report.md` and `evidence.json` state them in
full, as conditions, not as things that happened (decision 0159 item 8):

- decision 0159 items 2 to 5: the owner's steps before the run (every client stopped, every
  account cleared and checked in QFEX's app, and the wait after the check), every unnamed
  subaccount empty and idle through the window, and the owner's steps after the run;
- that from the first read before the step to the last read after it, nothing but the probe
  connected to or traded on any account of the user (decision 0159 item 8).

`crates/venues/fbc-venue-qfex/tests/trades_by_order_production.rs` holds this README and
`report.md` to `evidence.json`: the table, the counts, the flags and page sizes, the request's
form, the reads and the blanked members.
