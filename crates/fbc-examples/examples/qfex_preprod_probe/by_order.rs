//! The trades-by-order step (FBC-cz6w; decision 0164 item 11): what each named account's
//! read-only capture of decision 0164 item 5's per-order `get_user_trades` read showed, kept as
//! counts, and the report's and the evidence's account of it.
//!
//! `--trades-by-order <MAX_ORDERS>` runs it, under `--production` alone and as a run of its own,
//! beside no `--arm`, `--place-stages` or `--hold-secs` (`probe_args.rs`), so nothing in the run
//! arms or places. After the reads of every named account the probe makes before any session,
//! for each named account in turn, `stage.rs` opens one trade socket that sends its
//! authentication and then `get_user_trades` pages alone: no arm, no subscription, no place and
//! no cancel. On it:
//!
//! - **the whole read**: the account's whole trade history, from `start_ts` 0 at the configured
//!   page size (`--page-size`, the `qfex.exec.page_size` every session's resync takes), as
//!   `Run::listed_trades` reads it before a session (FBC-qc6y): until a short page, a full page
//!   repeating the page before it, row for row, or `stage::AFTER_PATIENCE` from its start, each
//!   distinct order id its rows name kept in memory, in the order first seen, up to
//!   `MAX_ORDERS`, with the trade ids it was listed with;
//! - **the reads by order**: for each kept order, decision 0164 item 5's request, its body
//!   `fbc_venue_qfex::account_reads::user_trades_by_order_body` for the order's venue id, first at
//!   the configured page size, then at a page size of 1, each paged by offset until a short page,
//!   a full page adding no trade id an earlier page of that read gave (0164 item 7), its bound of
//!   pages ([`bound`]) or `stage::AFTER_PATIENCE` from its start, one page in flight at a time;
//! - **the never-placed id**: one page, at the configured page size, asked for a venue order id
//!   this run made from its own nonce source (QFEX's OS random source) once the whole read
//!   ended, made again until no row of the whole read names it, so none it named is ever sent.
//!
//! Every frame is charged to the run's shared limiter first, and one without room is not sent,
//! nothing written, recorded as the end of its read alone ([`End::Failed`]). A provider rate
//! refusal on the socket (a `RateLimited` err, a refusal in a frame kept whole read in memory, a
//! rise in the limiter's rejected count) stops the step and the run ([`Halt::Refused`]); so does
//! the owner's Ctrl-C ([`Halt::Interrupted`]), one pressed while a step socket closes included
//! (one pressed as it closes after the step halted is dropped unrecorded). Any other answer that
//! is no page ends that read alone, recorded ([`End::NotAPage`]). A page whose write did not
//! finish (the socket refused its frame or took it not within `--read-wait-ms`, after it may have
//! been queued, [`End::Unwritten`]) and a page not answered within `--read-wait-ms`
//! ([`End::Unanswered`]) each end the account's reads, no further request written on its socket,
//! only its close, which may carry the queued frame out, since a late answer could no longer be
//! paired with its request ([`AccountRun::unpaired`]). Such a frame is not counted among the
//! frames written but apart, as one that may still have reached QFEX
//! ([`AccountRun::sent_unfinished`]). Then every named account is read again, as after the hold.
//! No id, price, size or amount is kept past the step: what the report and the evidence give are
//! counts, flags, the envelope's name and fences met (0164 item 11), and no frame is journaled
//! or written.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::Write as _;

use serde_json::{Value, json};

use crate::hold;

/// What the reads before the step, and the step's own sockets, are reported under, in place of
/// a session's name.
pub const BY_ORDER: &str = "the trades-by-order step";

/// What the reads of every named account after the step are reported under.
pub const AFTER_BY_ORDER: &str = "after the trades-by-order step";

/// The most orders `--trades-by-order` takes. Each order costs at most its whole-read rows and
/// four pages more at the two page sizes ([`bound`]), each one round trip on one socket and half
/// a unit of the rate page's weight: a hundred orders of a few rows each keep the step within a
/// few minutes and far inside the shared limiter's Normal room per minute, and decision 0164 item
/// 11 asks for orders "up to a number the run sets", not for the whole history.
pub const MAX_ORDERS: u16 = 100;

/// The ticket the step's evidence fills: the owner's run of it (FBC-0hkx), as a place-stage
/// run's evidence names FBC-9sk2.
pub const RUN_TICKET: &str = "FBC-0hkx";

/// The ticket that built the step.
pub const BUILT_BY: &str = "FBC-cz6w";

/// What `--trades-by-order` asks for.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct ByOrder {
    /// The most orders of the whole read whose trades are asked by order id, 1 to
    /// [`MAX_ORDERS`].
    pub max_orders: u16,
    /// What a test asks of the step beyond its flags: never in the program.
    #[cfg(test)]
    pub test: crate::probe_args::StepHooks,
}

/// The most pages one read by order asks, for an order the whole read listed with `rows` rows,
/// at a page size of `limit`: enough for those rows and one page more, so a row the whole read
/// did not list still shows, and never a read without end (decision 0164 item 7 bounds the
/// codec's alike).
pub fn bound(rows: usize, limit: u16) -> u64 {
    let rows = u64::try_from(rows).unwrap_or(u64::MAX);
    (rows / u64::from(limit.max(1))).saturating_add(2)
}

/// How one paging read ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum End {
    /// A page shorter than its limit, an empty one included.
    Short,
    /// A full page adding no trade id an earlier page of the read gave (a read by order, 0164
    /// item 7), or repeating the page before it row for row (the whole read, as FBC-qc6y's).
    Repeated,
    /// Its bound of pages reached, the last page full ([`bound`]).
    Bound,
    /// `stage::AFTER_PATIENCE` passed before its next page.
    Patience,
    /// Its next page not sent, nothing written: the shared limiter had no room for it, or its
    /// frame could not be built. Why, never a value.
    Failed(String),
    /// Its page's write did not finish: the socket refused its frame or took it not within
    /// `--read-wait-ms`, after the frame may have been queued or partly written, so it may yet go
    /// out with the socket's next write and its answer come after a later request's (Codex's
    /// review of PR #319). Why, never a value.
    Unwritten(String),
    /// Its page not answered within `--read-wait-ms`, or the socket closed: why.
    Unanswered(String),
    /// An answer that is no page, an err among them: what it was, never a value.
    NotAPage(String),
}

impl End {
    /// What the report says of it.
    pub fn says(&self) -> String {
        match self {
            End::Short => "a short page".to_owned(),
            End::Repeated => "a full page that gave no new row".to_owned(),
            End::Bound => "its bound of pages, its last page full".to_owned(),
            End::Patience => "the step's patience of 60 s, its pages not all read".to_owned(),
            End::Failed(why) => format!("a page not sent ({why})"),
            End::Unwritten(why) => format!("a page whose write did not finish ({why})"),
            End::Unanswered(why) => format!("a page not answered ({why})"),
            End::NotAPage(what) => format!("an answer that is no page ({what})"),
        }
    }

    /// Whether the socket's later answers can no longer be paired with their requests after it:
    /// a page whose write did not finish, or one not answered, either of whose answers may come
    /// after a later request is sent ([`AccountRun::unpaired`]).
    pub fn unpairs(&self) -> bool {
        matches!(self, End::Unwritten(_) | End::Unanswered(_))
    }

    /// Whether the read ended on what it measures: a short page, a page that gave nothing new
    /// or its bound. Any other end leaves its record incomplete.
    pub fn measured(&self) -> bool {
        matches!(self, End::Short | End::Repeated | End::Bound)
    }
}

/// One paging read's rows, in page order, each by the order and the trade it names: in memory
/// alone, never written.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Paged {
    pub rows: Vec<(Option<String>, Option<String>)>,
    pub pages: u64,
    pub end: Option<End>,
}

impl Paged {
    /// How it ended.
    pub fn ended(&self) -> End {
        self.end.clone().unwrap_or(End::Short)
    }

    /// The trade ids of its rows naming `asked`.
    fn trades_of(&self, asked: &str) -> BTreeSet<&str> {
        let ours = self
            .rows
            .iter()
            .filter(|(o, _)| o.as_deref() == Some(asked));
        ours.filter_map(|(_, t)| t.as_deref()).collect()
    }
}

/// One order the whole read named, its id in memory alone: the trade ids and the rows it was
/// listed with.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Listing {
    pub order: String,
    pub trades: BTreeSet<String>,
    pub rows: usize,
}

/// What the whole read `paged` showed ([`Whole`]); the orders it named in a venue id's form
/// (`form`), in the order first seen, up to `max`, each with the trade ids and rows it was
/// listed with; and every order it named, whatever its form, which the never-placed id must not
/// be.
pub fn listing(
    paged: &Paged,
    max: u16,
    form: impl Fn(&str) -> bool,
) -> (Whole, Vec<Listing>, HashSet<String>) {
    let count = |n: usize| u64::try_from(n).unwrap_or(u64::MAX);
    let mut whole = Whole {
        pages: paged.pages,
        rows: count(paged.rows.len()),
        end: paged.end.clone(),
        ..Whole::default()
    };
    let mut named: Vec<Listing> = Vec::new();
    let mut at: HashMap<String, usize> = HashMap::new();
    for (order, trade) in &paged.rows {
        whole.untraded += u64::from(trade.is_none());
        whole.unnamed += u64::from(order.is_none());
        let Some(order) = order else { continue };
        let n = *at.entry(order.clone()).or_insert_with(|| {
            named.push(Listing {
                order: order.clone(),
                ..Listing::default()
            });
            named.len() - 1
        });
        named[n].rows += 1;
        named[n].trades.extend(trade.clone());
    }
    let all: HashSet<String> = named.iter().map(|l| l.order.clone()).collect();
    let (formed, unformed): (Vec<Listing>, Vec<Listing>) =
        named.into_iter().partition(|l| form(&l.order));
    let max = usize::from(max);
    whole.orders = count(all.len());
    whole.unformed = count(unformed.len());
    whole.kept = count(formed.len().min(max));
    whole.beyond = count(formed.len().saturating_sub(max));
    (whole, formed.into_iter().take(max).collect(), all)
}

/// A venue order id's text in a UUID's form, version 4, made from `bits`, nonces of the run's
/// own source (QFEX's OS random source): an id QFEX never gave an order of the account, asked
/// for once, and kept for the run alone.
pub fn uuid(bits: &[u64]) -> String {
    let hex: String = bits.iter().map(|b| format!("{b:016x}")).collect();
    let mut hex = format!("{hex:0>32}").into_bytes();
    hex.truncate(32);
    hex[12] = b'4';
    hex[16] = b'8';
    let hex = String::from_utf8_lossy(&hex).into_owned();
    let (a, b, c, d, e) = (
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..],
    );
    format!("{a}-{b}-{c}-{d}-{e}")
}

/// What the read by order at the configured page size showed of one order against the whole
/// read: judged only when it ended on a short page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sized {
    pub end: End,
    pub judged: bool,
    /// Trade ids the whole read listed for the order that no row naming it gave.
    pub missing: usize,
    /// Trade ids rows naming the order gave that the whole read did not list for it.
    pub extra: usize,
}

impl Sized {
    /// Whether it gave exactly the trade ids the whole read listed.
    pub fn equal(&self) -> bool {
        self.judged && self.missing == 0 && self.extra == 0
    }
}

/// The read at the configured page size, judged against `whole`, the trade ids the whole read
/// listed for `asked`.
pub fn judge_sized(whole: &BTreeSet<String>, asked: &str, paged: &Paged) -> Sized {
    let gave = paged.trades_of(asked);
    let end = paged.ended();
    Sized {
        judged: end == End::Short,
        missing: whole.iter().filter(|t| !gave.contains(t.as_str())).count(),
        extra: gave.iter().filter(|t| !whole.contains(**t)).count(),
        end,
    }
}

/// What the read at a page size of 1 showed of one order (0164 item 11's third count).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum One {
    /// The whole read listed it with fewer than two rows, so it is not judged here.
    Fewer,
    /// Each next offset gave a row no page before it gave, and every trade the whole read
    /// listed for it came, the read ending on a short page.
    Fresh,
    /// A page gave a row an earlier page gave.
    Repeated,
    /// It ended on a short page with a trade the whole read listed for it never given.
    Skipped,
    /// Not judged: it did not end on a short page, or a row gave no trade id.
    Unjudged,
}

/// The read at a page size of 1 judged against `whole`, the trade ids the whole read listed for
/// `asked`, which it listed in `rows` rows.
pub fn judge_one(whole: &BTreeSet<String>, rows: usize, asked: &str, paged: &Paged) -> One {
    if rows < 2 {
        return One::Fewer;
    }
    let mut seen = HashSet::new();
    let repeated = (paged.rows.iter()).any(|(_, t)| t.as_deref().is_some_and(|t| !seen.insert(t)));
    let untraded = paged.rows.iter().any(|(_, t)| t.is_none());
    let gave = paged.trades_of(asked);
    match (repeated, untraded || paged.ended() != End::Short) {
        (true, _) => One::Repeated,
        (false, true) => One::Unjudged,
        _ if whole.iter().all(|t| gave.contains(t.as_str())) => One::Fresh,
        _ => One::Skipped,
    }
}

/// One kept order's reads by order, its id kept nowhere.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderRun {
    /// The rows the whole read listed for it.
    pub whole_rows: usize,
    pub sized: Sized,
    /// How the read at a page size of 1 ended, and what it showed.
    pub one_end: End,
    pub one: One,
}

/// The whole read of one account's trades.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Whole {
    pub pages: u64,
    pub rows: u64,
    /// Rows naming no order.
    pub unnamed: u64,
    /// Rows with no trade id.
    pub untraded: u64,
    /// Distinct orders its rows named.
    pub orders: u64,
    /// Orders kept for the reads by order: the first `MAX_ORDERS` in a venue id's form.
    pub kept: u64,
    /// Orders in a venue id's form past `MAX_ORDERS`, not asked.
    pub beyond: u64,
    /// Orders named in no venue id's form, which no request can name.
    pub unformed: u64,
    pub end: Option<End>,
}

/// What the never-placed id's page showed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Never {
    /// Not asked: why.
    NotAsked(&'static str),
    /// Asked: how its page ended and how many rows it listed.
    Read { end: End, rows: usize },
}

impl Never {
    /// Whether its page was read to an end it measures ([`End::measured`]): only then do its
    /// rows say what QFEX lists for it.
    pub fn read(&self) -> bool {
        matches!(self, Never::Read { end, .. } if end.measured())
    }

    /// Whether its page listed no row, or `None` when no page was read to a measured end: a
    /// page not sent, not answered, or answered with no page (an err among them) is no empty
    /// page.
    pub fn empty(&self) -> Option<bool> {
        match self {
            Never::Read { rows, .. } if self.read() => Some(*rows == 0),
            _ => None,
        }
    }
}

impl Default for Never {
    fn default() -> Never {
        Never::NotAsked(NEVER_UNASKED)
    }
}

/// Why the never-placed id was not asked when the account's reads ended first.
pub const NEVER_UNASKED: &str = "the account's reads ended before it";

/// The step on one named account.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AccountRun {
    /// `primary` or `subaccount`: never an id.
    pub account: &'static str,
    pub opened: bool,
    pub authenticated: bool,
    /// The frames it wrote, their writes finished, by what they were.
    pub sent_auth: u64,
    pub sent_whole: u64,
    pub sent_by_order: u64,
    /// The frames whose write did not finish ([`End::Unwritten`]), counted apart from those
    /// written: at most one, since it ends the account's reads, and one that may still have
    /// reached QFEX, since it may sit queued on the socket, which its close carries out.
    pub sent_unfinished: u64,
    pub whole: Whole,
    pub orders: Vec<OrderRun>,
    /// Kept orders whose reads by order were not made: the account's reads ended first.
    pub unasked: u64,
    /// Rows on a page asked by order id naming another order.
    pub other_rows: u64,
    /// Rows on a page asked by order id naming no order.
    pub unnamed_rows: u64,
    pub never: Never,
    /// Each envelope the pages asked by order id came in, by its name: the pages, and those of
    /// them stating a whole `count`.
    pub envelopes: BTreeMap<&'static str, [u64; 2]>,
    /// The most rows one page asked by order id gave, by the limit it asked.
    pub most_rows: BTreeMap<u16, usize>,
    /// Each envelope the whole read's pages came in, by its name, as [`AccountRun::envelopes`]
    /// counts them.
    pub whole_envelopes: BTreeMap<&'static str, [u64; 2]>,
    /// The most rows one page of the whole read gave, at the configured page size, or `None`
    /// when none was read: a page QFEX cut below its limit ends the whole read as a short page
    /// would, so this is given beside the limit (decision 0164 item 11).
    pub whole_most_rows: Option<usize>,
    /// What kept its reads from running their course: why, never a value.
    pub error: Option<String>,
}

impl AccountRun {
    /// Records one page asked by order id: its envelope, whether it stated a count, and its
    /// rows against `limit`.
    pub fn page(&mut self, envelope: &'static str, counted: bool, limit: u16, rows: usize) {
        let seen = self.envelopes.entry(envelope).or_default();
        seen[0] += 1;
        seen[1] += u64::from(counted);
        let most = self.most_rows.entry(limit).or_default();
        *most = (*most).max(rows);
    }

    /// Records one page of the whole read: its envelope, whether it stated a count, and its
    /// rows.
    pub fn whole_page(&mut self, envelope: &'static str, counted: bool, rows: usize) {
        let seen = self.whole_envelopes.entry(envelope).or_default();
        seen[0] += 1;
        seen[1] += u64::from(counted);
        self.whole_most_rows = Some(self.whole_most_rows.unwrap_or(0).max(rows));
    }

    /// Counts the rows of `paged`, asked by `asked`, naming another order or none.
    pub fn others(&mut self, asked: &str, paged: &Paged) {
        for (order, _) in &paged.rows {
            match order.as_deref() {
                None => self.unnamed_rows += 1,
                Some(order) if order != asked => self.other_rows += 1,
                Some(_) => {}
            }
        }
    }

    /// Refuses `end`, a read's, when its last page's write did not finish or it went unanswered
    /// ([`End::unpairs`]): then the socket's later answers could no longer be paired with their
    /// requests, so the account's reads end there, its `left` kept orders not asked (and its
    /// never-placed id not asked either, when it was not the last), and why is returned for the
    /// account's error. A page not sent, nothing written, or answered with no page ends its read
    /// alone.
    pub fn unpaired(&mut self, end: &End, left: usize) -> Result<(), String> {
        if !end.unpairs() {
            return Ok(());
        }
        self.unasked = u64::try_from(left).unwrap_or(u64::MAX);
        Err(format!(
            "{}: the socket's later answers could no longer be paired with their requests, so \
             its reads ended there",
            end.says()
        ))
    }

    /// Orders whose read at the configured page size gave exactly the whole read's trade ids.
    pub fn equal(&self) -> usize {
        self.orders.iter().filter(|o| o.sized.equal()).count()
    }

    /// Orders judged at the configured page size that did not.
    pub fn differing(&self) -> usize {
        let judged = self.orders.iter().filter(|o| o.sized.judged).count();
        judged - self.equal()
    }

    /// Across the differing orders, the trade ids missing and those extra.
    pub fn missing_extra(&self) -> (usize, usize) {
        let differ = self
            .orders
            .iter()
            .filter(|o| o.sized.judged && !o.sized.equal());
        differ.fold((0, 0), |(m, x), o| (m + o.sized.missing, x + o.sized.extra))
    }

    /// Orders not judged at the configured page size.
    pub fn sized_unjudged(&self) -> usize {
        self.orders.iter().filter(|o| !o.sized.judged).count()
    }

    /// At a page size of 1, among orders the whole read listed with two or more rows: how many
    /// were fresh, repeated, skipped and not judged.
    pub fn ones(&self) -> [usize; 4] {
        let n = |want: One| self.orders.iter().filter(|o| o.one == want).count();
        [
            n(One::Fresh),
            n(One::Repeated),
            n(One::Skipped),
            n(One::Unjudged),
        ]
    }

    /// Orders asked by order id that the whole read listed with two or more rows.
    pub fn two_rows(&self) -> usize {
        self.orders.iter().filter(|o| o.whole_rows >= 2).count()
    }

    /// Whether its record is whole: the socket authenticated, the whole read ended on a short
    /// page, every kept order read at both page sizes to a measured end, and the never-placed
    /// id's page read to one.
    pub fn whole_record(&self) -> bool {
        let read = |o: &OrderRun| o.sized.end.measured() && o.one_end.measured();
        let never = self.never.read();
        self.authenticated
            && self.error.is_none()
            && self.whole.end == Some(End::Short)
            && self.unasked == 0
            && self.orders.iter().all(read)
            && never
    }
}

/// What ended the step.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Ended {
    /// Every named account's reads ran.
    #[default]
    Finished,
    /// The owner's Ctrl-C.
    Interrupted,
    /// A provider rate refusal, and where it was met.
    Refused(&'static str),
}

/// What stops the step and the run.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Halt {
    Interrupted,
    /// A provider rate refusal, and where it was met.
    Refused(&'static str),
}

impl From<Halt> for Ended {
    fn from(halt: Halt) -> Ended {
        match halt {
            Halt::Interrupted => Ended::Interrupted,
            Halt::Refused(at) => Ended::Refused(at),
        }
    }
}

/// Where a provider rate refusal was met, as the report names it.
pub const AT_AUTH: &str = "the step socket's authentication";
pub const AT_WHOLE: &str = "the whole read";
pub const AT_BY_ORDER: &str = "a page asked by order_id";
pub const AT_NEVER: &str = "the never-placed id's page";

/// The step, as the evidence keeps it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ByOrderRun {
    pub max_orders: u16,
    /// The configured page size, `--page-size`.
    pub page_size: u16,
    /// How many accounts the run's configuration names.
    pub named: usize,
    pub accounts: Vec<AccountRun>,
    pub ended: Ended,
    /// Why the reads of every named account after the step stopped the run, or `None` when each
    /// showed no open order and flat positions. They are made whatever ended the step.
    pub read_after: Option<String>,
}

impl ByOrderRun {
    /// Whether the step did all it asks: every named account's reads ran, each record whole,
    /// and every named account read clean after it.
    pub fn ok(&self) -> bool {
        self.ended == Ended::Finished
            && self.accounts.len() == self.named
            && self.accounts.iter().all(AccountRun::whole_record)
            && self.read_after.is_none()
    }

    /// Why the step stops the run, or `None` when nothing does.
    pub fn stops(&self) -> Option<String> {
        let ended = match self.ended {
            Ended::Finished => None,
            Ended::Interrupted => Some("the owner's interrupt (Ctrl-C) ended it".to_owned()),
            Ended::Refused(at) => Some(format!("a provider rate refusal on {at}")),
        };
        let after = (self.read_after.as_ref()).map(|why| format!("after it: {why}"));
        let said: Vec<String> = ended.into_iter().chain(after).collect();
        (!said.is_empty()).then(|| format!("the trades-by-order step: {}", said.join("; ")))
    }
}

/// Decision 0164 item 5's request, as the report shows its shape.
pub const REQUEST: &str =
    r#"{"type":"get_user_trades","params":{"limit":L,"offset":O,"order_id":"V"}}"#;

/// The condition of the step's run that stands in place of the hold's second (decision 0159
/// item 8).
pub const SOLE_CONDITION: &str = "that from the first read before the step to the last read \
     after it nothing but the probe connects to or trades on any account of the user (decision \
     0159 item 8)";

/// What the step does not measure.
pub const NOT_MEASURED: &str = "Not measured by the step: how long QFEX's history takes to list \
     a fill after its fill_response (decision 0164 item 12: the step places nothing, so it makes \
     no fill); the read of an order placed or filled while it reads; orders past \
     --trades-by-order, and every order and row past a cut of the whole read; and a page cut below \
     its limit before an order's last row, which reads as a short page (the most rows one page \
     gave are given beside each limit asked, for decision 0164 item 11's last count). Likewise \
     the whole read counts as whole at its first short page, so a page QFEX cut below its limit \
     before the history's end would read as that end (the most rows one of its pages gave are \
     given beside its limit).";

/// What the report's files section says of a trades-by-order run.
pub const FILES: &str = "The trades-by-order step writes no frame slice and no fixture: its \
     frames are journaled nowhere, and its report and evidence hold counts, flags, names and \
     fences met alone. Not checked by the probe: the conditions of the run of decision 0159 items \
     2 to 5, as the accounts section states them, and that nothing but the probe connected to or \
     traded on any account of the user from the first read to the last (decision 0159 item 8).";

fn yn(b: bool) -> &'static str {
    if b { "yes" } else { "no" }
}

/// What the report says of the whole read.
fn whole_says(w: &Whole) -> String {
    let end = w.end.as_ref().map_or("not made".to_owned(), End::says);
    let cut = match &w.end {
        Some(End::Short) => "whole".to_owned(),
        None => "not made".to_owned(),
        Some(_) => {
            format!("CUT, at {end}: each comparison below is of the rows read before the cut alone")
        }
    };
    format!(
        "{cut}; {} pages, {} rows, {} distinct orders named ({} kept, {} past --trades-by-order, \
         {} in no venue id's form), {} rows naming no order, {} rows with no trade id",
        w.pages, w.rows, w.orders, w.kept, w.beyond, w.unformed, w.unnamed, w.untraded
    )
}

/// What the report says of the never-placed id's page.
fn never_says(n: &Never) -> String {
    match n {
        Never::Read { end, .. } if !n.read() => format!("no page read ({})", end.says()),
        Never::Read { end, rows: 0 } => format!("an empty page ({})", end.says()),
        Never::Read { end, rows } => format!("**{rows} rows** ({})", end.says()),
        Never::NotAsked(why) => format!("not asked: {why}"),
    }
}

/// The envelopes, as the report lists them.
fn envelopes_says(a: &AccountRun) -> String {
    let each = a.envelopes.iter().map(|(name, [pages, counted])| {
        format!("`{name}` on {pages} pages, {counted} of them with a whole count")
    });
    let each: Vec<String> = each.collect();
    match each.is_empty() {
        true => "none (no page asked by order_id was read)".to_owned(),
        false => each.join("; "),
    }
}

/// The whole read's pages, as the report lists them: their envelopes, and the most rows one
/// gave beside `limit`, the configured page size.
fn whole_pages_says(a: &AccountRun, limit: u16) -> String {
    let each = a.whole_envelopes.iter().map(|(name, [pages, counted])| {
        format!("`{name}` on {pages} pages, {counted} of them with a whole count")
    });
    let each: Vec<String> = each.collect();
    match a.whole_most_rows {
        None => "none read".to_owned(),
        Some(most) => format!(
            "{}; the most rows one gave: {most}, beside the limit asked, {limit}",
            each.join("; ")
        ),
    }
}

/// The most rows by limit, as the report lists them.
fn most_says(a: &AccountRun) -> String {
    let each = (a.most_rows.iter()).map(|(limit, rows)| format!("limit {limit}: {rows} rows"));
    let each: Vec<String> = each.collect();
    match each.is_empty() {
        true => "none".to_owned(),
        false => each.join("; "),
    }
}

/// How the reads at one page size ended, counted by end.
fn ends_says(ends: impl Iterator<Item = End>) -> String {
    let mut by: BTreeMap<String, usize> = BTreeMap::new();
    for end in ends {
        *by.entry(end.says()).or_default() += 1;
    }
    let each: Vec<String> = by.iter().map(|(end, n)| format!("{end} {n}")).collect();
    match each.is_empty() {
        true => "none".to_owned(),
        false => each.join("; "),
    }
}

/// What the report says at a page size of 1.
fn ones_says(a: &AccountRun) -> String {
    let [fresh, repeated, skipped, unjudged] = a.ones();
    match a.two_rows() {
        0 => "no order the whole read listed and the step asked had two or more rows, so no \
              offset after the first was judged"
            .to_owned(),
        n => format!(
            "of {n} orders the whole read listed with two or more rows: each next offset gave a \
             row no page before it gave on {fresh}; a page repeated a row on {repeated}; a trade \
             the whole read listed never came on {skipped}; not judged {unjudged}"
        ),
    }
}

/// The report's section on the step, run on QFEX `environment`.
pub fn markdown(s: &mut String, run: &ByOrderRun, environment: &str) {
    let result = if run.ok() { "complete" } else { "INCOMPLETE" };
    let ended = match run.ended {
        Ended::Finished => "every named account's reads ran".to_owned(),
        Ended::Interrupted => "the owner's interrupt (Ctrl-C)".to_owned(),
        Ended::Refused(at) => format!("a provider rate refusal on {at}, which stops the run"),
    };
    let _ = writeln!(
        s,
        "## Trades by order ({BUILT_BY}, decision 0164 item 11)\n\n\
         On QFEX {environment}, for each named account in turn, one trade socket that sent its \
         authentication and then `get_user_trades` pages alone: it never armed, placed, \
         cancelled or subscribed, so it made no fill. Each frame was charged to the run's shared \
         limiter first. Each page asked by order is decision 0164 item 5's request, written by \
         the adapter's `user_trades_by_order_body` for the order's venue id: `{REQUEST}`, with \
         no `start_ts` and no `end_ts`. First the account's whole trade history, from \
         `start_ts` 0 at the configured page size, as the read before a session reads it \
         (FBC-qc6y, cut at 60 s or at a full page repeating the page before it); then, for each \
         order it named, up to --trades-by-order ({}), its trades asked by order id at the \
         configured page size ({}) and at a page size of 1, each paged by offset to a short \
         page, a full page that gave no new row, or its bound of pages (the order's rows and \
         one page more); then one page asked for an id this run made, which no row of the whole \
         read named, and never placed. Every \
         id was kept in memory alone, for the run, and none is written here: what follows are \
         counts and fences met. Ended by: {ended}. Result: {result}.\n\n\
         Every account the run's configuration names was read before the step and again after \
         it (the accounts table's rows `before {BY_ORDER}` and `{AFTER_BY_ORDER}`). \
         **Conditions of the run, which the probe cannot check:** {}; and {SOLE_CONDITION}.\n",
        run.max_orders,
        run.page_size,
        hold::CONDITIONS[0],
    );
    for a in &run.accounts {
        let (missing, extra) = a.missing_extra();
        let sized = ends_says(a.orders.iter().map(|o| o.sized.end.clone()));
        let one = ends_says(a.orders.iter().map(|o| o.one_end.clone()));
        let _ = writeln!(
            s,
            "### {}\n\n\
             - Socket opened: {}; authenticated: {}\n\
             - Frames written: {} authentication, {} pages of the whole read, {} pages asked by \
               order_id; besides them, frames whose write did not finish, which may still have \
               reached QFEX: {}\n\
             - The whole read: {}\n\
             - The whole read's pages: {}\n\
             - Orders asked by order_id: {}; kept and not asked, its reads having ended first: \
               {}\n\
             - Rows on a page asked by order_id naming another order: {}; naming no order: {}\n\
             - At the configured page size ({}): orders whose trade ids equal those the whole \
               read listed {}; differing {} (rows missing {missing}, rows extra {extra}); not \
               judged {}; their reads ended by: {sized}\n\
             - At a page size of 1: {}; their reads ended by: {one}\n\
             - The never-placed id: {}\n\
             - Envelopes of the pages asked by order_id: {}\n\
             - The most rows one page asked by order_id gave, beside the limit asked: {}\n\
             - Error: {}\n",
            a.account,
            yn(a.opened),
            yn(a.authenticated),
            a.sent_auth,
            a.sent_whole,
            a.sent_by_order,
            a.sent_unfinished,
            whole_says(&a.whole),
            whole_pages_says(a, run.page_size),
            a.orders.len(),
            a.unasked,
            a.other_rows,
            a.unnamed_rows,
            run.page_size,
            a.equal(),
            a.differing(),
            a.sized_unjudged(),
            ones_says(a),
            never_says(&a.never),
            envelopes_says(a),
            most_says(a),
            a.error.as_deref().unwrap_or("none"),
        );
    }
    let after = (run.read_after.as_ref()).map_or_else(
        || "every named account showed no open order and flat positions, as before it".to_owned(),
        |why| format!("STOPPED: {why}"),
    );
    let _ = writeln!(s, "Accounts read after it: {after}.\n\n{NOT_MEASURED}\n");
}

/// The end of a read, as the evidence names it.
fn end_json(end: &End) -> Value {
    Value::String(end.says())
}

/// The evidence's entry for the step.
pub fn to_json(run: &ByOrderRun, environment: &str) -> Value {
    let accounts: Vec<Value> = (run.accounts.iter())
        .map(|a| {
            let (missing, extra) = a.missing_extra();
            let [fresh, repeated, skipped, unjudged] = a.ones();
            let w = &a.whole;
            let never = match &a.never {
                Never::Read { end, rows } => {
                    let (ended, read, empty) = (end_json(end), a.never.read(), a.never.empty());
                    json!({"asked": true, "read": read, "empty": empty, "rows": rows,
                        "ended": ended})
                }
                other => json!({"asked": false, "why": never_says(other)}),
            };
            let envelopes: BTreeMap<&str, Value> = (a.envelopes.iter())
                .map(|(name, [pages, counted])| {
                    (*name, json!({"pages": pages, "with_whole_count": counted}))
                })
                .collect();
            let most: BTreeMap<String, usize> = (a.most_rows.iter())
                .map(|(l, r)| (l.to_string(), *r))
                .collect();
            let whole_envelopes: BTreeMap<&str, Value> = (a.whole_envelopes.iter())
                .map(|(name, [pages, counted])| {
                    (*name, json!({"pages": pages, "with_whole_count": counted}))
                })
                .collect();
            // Each comparison is of the rows the whole read gave; when it was cut, of those
            // before the cut alone.
            let against = w.end == Some(End::Short);
            json!({"account": a.account, "opened": a.opened, "authenticated": a.authenticated,
                "frames_sent": {"authentication": a.sent_auth, "whole_read_pages": a.sent_whole,
                    "by_order_pages": a.sent_by_order},
                "frames_write_unfinished": a.sent_unfinished,
                "whole_read": {"whole": w.end == Some(End::Short),
                    "ended": w.end.as_ref().map(end_json), "pages": w.pages, "rows": w.rows,
                    "orders_named": w.orders, "orders_kept": w.kept,
                    "orders_past_max": w.beyond, "orders_in_no_venue_id_form": w.unformed,
                    "rows_naming_no_order": w.unnamed, "rows_with_no_trade_id": w.untraded,
                    "envelopes": whole_envelopes, "most_rows": a.whole_most_rows,
                    "limit": run.page_size},
                "orders_asked": a.orders.len(), "orders_kept_not_asked": a.unasked,
                "rows_naming_another_order": a.other_rows, "rows_naming_no_order": a.unnamed_rows,
                "configured_page_size": {"equal": a.equal(), "differing": a.differing(),
                    "rows_missing": missing, "rows_extra": extra,
                    "not_judged": a.sized_unjudged(), "against_a_whole_read": against},
                "page_size_one": {"orders_with_two_or_more_rows": a.two_rows(),
                    "each_next_offset_new": fresh, "repeated": repeated, "skipped": skipped,
                    "not_judged": unjudged, "against_a_whole_read": against},
                "never_placed": never, "envelopes": envelopes,
                "most_rows_by_limit": most, "record_whole": a.whole_record(), "error": a.error})
        })
        .collect();
    let read_after =
        (run.read_after.as_ref()).map_or(json!("clean"), |why| json!({"stopped": why}));
    let ended = match run.ended {
        Ended::Finished => json!("finished"),
        Ended::Interrupted => json!("interrupted"),
        Ended::Refused(at) => json!({"provider_rate_refusal": at}),
    };
    json!({"built_by": BUILT_BY, "decision": "0164", "environment": environment,
        "max_orders": run.max_orders, "configured_page_size": run.page_size,
        "armed": false, "placed": false, "ok": run.ok(), "ended": ended,
        "accounts": accounts, "accounts_read_after": read_after,
        "conditions_not_checked": [hold::CONDITIONS[0], SOLE_CONDITION],
        "not_measured": NOT_MEASURED, "ids_kept_past_the_run": false})
}
