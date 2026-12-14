//! FBC-yepi's proof of decision 0159's Consequences ("The proof"): the probe's texts, its crate
//! doc, the examples' README and `AGENTS.md` state decision 0159's conditions on every account of
//! the user and on a subaccount the configuration does not name, and none says that the user has
//! no such subaccount or that the probe reads every account of the user. The runs' reports and
//! evidence are asserted in the tests of each run kind; these tests are pure and open no
//! connection.

use super::*;

/// The probe's sources the record names (decision 0159's Consequences), each by its file name.
const SOURCES: [(&str, &str); 10] = [
    (
        "report.rs",
        include_str!("../../examples/qfex_preprod_probe/report.rs"),
    ),
    (
        "hold.rs",
        include_str!("../../examples/qfex_preprod_probe/hold.rs"),
    ),
    (
        "taker.rs",
        include_str!("../../examples/qfex_preprod_probe/taker.rs"),
    ),
    (
        "answers.rs",
        include_str!("../../examples/qfex_preprod_probe/answers.rs"),
    ),
    (
        "refusals.rs",
        include_str!("../../examples/qfex_preprod_probe/refusals.rs"),
    ),
    (
        "market.rs",
        include_str!("../../examples/qfex_preprod_probe/market.rs"),
    ),
    (
        "places.rs",
        include_str!("../../examples/qfex_preprod_probe/places.rs"),
    ),
    (
        "probe_args.rs",
        include_str!("../../examples/qfex_preprod_probe/probe_args.rs"),
    ),
    (
        "main.rs",
        include_str!("../../examples/qfex_preprod_probe/main.rs"),
    ),
    (
        "stage.rs",
        include_str!("../../examples/qfex_preprod_probe/stage.rs"),
    ),
];
const LIB: &str = include_str!("../../src/lib.rs");
const README: &str = include_str!("../../README.md");
const AGENTS: &str = include_str!("../../../../AGENTS.md");

/// `text`, named `name`, holds every one of `said`.
fn holds_all(name: &str, text: &str, said: &[&str]) {
    for said in said {
        assert!(text.contains(said), "{name} lacks: {said}");
    }
}

/// `text`, named `name`, holds none of `not`.
fn holds_none(name: &str, text: &str, not: &[&str]) {
    for not in not {
        assert!(!text.contains(not), "{name} holds: {not}");
    }
}

#[test]
fn no_text_of_the_probe_crate_doc_readme_or_agents_md_says_the_user_has_no_unnamed_subaccount() {
    let lib = one_line_source(LIB);
    let readme = one_line(README);
    let agents = one_line(AGENTS);
    for (name, source) in SOURCES {
        holds_none(name, &one_line_source(source), &OLD);
    }
    holds_none("src/lib.rs", &lib, &OLD);
    holds_none("AGENTS.md", &agents, &OLD);
    holds_none("README.md", &readme, &OLD);
    holds_none("README.md", &readme, &["stays empty and idle:"]);

    // The README sets out the owner's steps before and after every run (decision 0159 items 2
    // to 5 and 8).
    holds_all(
        "README.md",
        &readme,
        &[
            "**Before and after every run** (decision 0159)",
            "a run may proceed while the user has any number of them",
            "and only once none rests on any account closes every position on every account",
            "Anything shown, but a position the app will not close, sends the owner back to step 1",
            "The run starts at least 60 s (decision 0128's declared window) after the check's time",
            "each subaccount the configuration does not name stays idle, and from the check on \
             also empty: it holds no position and no open order, TWAP or stop order",
            "no program or API client connects to it, a read-only one included",
            "So a run that arms (stage one with `--arm`, or the place stages) goes through a \
             SOCKS5 proxy (`--socks5`, which the commands below give) whose connections to QFEX \
             leave from a host the owner controls, other than the probe's",
            "the owner stops the proxy there (for an SSH tunnel, whose SOCKS port is on the \
             probe's host, the tunnel's session on the far host, not only its client) and starts \
             it again, before the hand actions",
            "After a run that armed with no such proxy, no hand action follows, and the window \
             stays open",
            "Where such an order was on the position's account and market, or the run wrote no \
             report, the position is closed only once the probe's read below, made after the \
             cancels, shows no open order on that account",
            "the read before the hold records each named account it reads, in turn, until one is \
             not clean",
            "once the hand actions' cancels are seen ended, and at least 60 s after the last app \
             session since the run closed",
            "one run that only holds (`--hold-secs 5`, with neither `--arm` nor `--place-stages`)",
            "The window's Stopped (step 1) holds for it, the hand actions stand for its Cleared \
             and Checked (steps 2 and 3), and it is no run for the hand actions or the falsifiers",
            "the owner looks in QFEX's app at the history of each subaccount the configuration \
             does not name since the check's time",
            "no further run of the probe is made until a decision record decides",
            "that steps 1 to 4 of \"Before and after every run\" above were made",
            "`--sole-trader` is the owner's declaration of the line above (decision 0148 item 7, \
             as decision 0159 item 6 reads it); the look after the run is not declared",
            "and `--reconciled` names them, never step 2's clearing",
            "the verdict decision 0135 item 2 asks for is \"not determinable\" (decision 0159 item \
             8)",
        ],
    );
    // Every command of a run that arms goes through a proxy (decision 0159 items 5 and 8).
    assert_eq!(
        README
            .matches("--arm primary --arm subaccount --socks5 <HOST:PORT> \\")
            .count(),
        2
    );
    assert!(README.contains("[--page-size <N>] --socks5 <HOST:PORT>"));
    assert!(!README.contains("[--socks5"));
    let main = SOURCES[8].1;
    assert_eq!(main.matches("--socks5 <HOST:PORT>").count(), 3);
    assert_eq!(
        main.matches("--arm primary --arm subaccount --socks5 <HOST:PORT> \\")
            .count(),
        1
    );
    assert_eq!(
        main.matches("--ledger-max-entries <N> --socks5 <HOST:PORT>")
            .count(),
        1
    );

    // The crate doc, the probe's module docs and the Layout entry say the same.
    holds_all(
        "src/lib.rs",
        &lib,
        &[
            "never a subaccount the configuration does not name, which a run admits only while \
             that subaccount is empty and idle from before the run until the owner's look after it \
             (decision 0159: before the run the owner stops every client of every account of the \
             user",
            "and waits at least 60 s after the app session of that check closed",
            "a run that arms goes through a SOCKS5 proxy whose connections to QFEX leave from a \
             host the owner controls, other than the probe's",
            "after the run the owner restarts that proxy there, makes the hand actions on the \
             named accounts and the probe's read",
            "after a run that armed with no such proxy no hand action follows",
        ],
    );
    holds_all(
        "main.rs",
        &one_line_source(main),
        &[
            "It never reads, arms or places on a subaccount the configuration does not name: a run \
             admits such a subaccount only while that subaccount is empty and idle",
        ],
    );
    holds_all(
        "stage.rs",
        &one_line_source(SOURCES[9].1),
        &[
            "no other connection of the user arms meanwhile, since none connects (decision 0159 \
             item 2)",
        ],
    );
    holds_all(
        "AGENTS.md",
        &agents,
        &[
            "never reads, arms or places on a subaccount the configuration does not name, every \
             run resting on the owner's steps of 0159 items 2 to 5",
            "a wait of at least 60 s after the app session of that check closed before the run",
            "each such subaccount idle, and empty from the check on",
            "a run that arms going through a SOCKS5 proxy whose connections to QFEX leave from a \
             host the owner controls other than the probe's",
            "after the run, that proxy restarted there",
            "the probe's read where 0159 item 5 asks for one, by a run that only holds",
            "the look at each such subaccount's history since the check's time",
            "but after a run that armed with no such proxy no hand action and the window staying \
             open until a record decides",
            "(0159 items 2 to 5; and, in place of 0146 item 3's assertion, nothing but the probe \
             connected to or traded on any account of the user from the first read to the last",
        ],
    );
}

#[test]
fn the_help_and_the_sole_trader_refusal_state_the_owners_steps_and_the_flags_reading() {
    let usage = one_line(&probe_args::usage());
    holds_all(
        "--help",
        &usage,
        &[
            "never reads, arms or places on a subaccount the configuration does not name",
            "Every run, whether or not such a subaccount exists, rests on the owner's steps of \
             decision 0159 items 2 to 5",
            "a read-only one included",
            "and only then closes every position",
            "anything shown but a position the app will not close sending the owner back to the \
             first step",
            "a position the app will not close keeping every run from starting until it is gone",
            "then closes that session, noting when it closed (the check's time), and starts the \
             run at least 60 s after the check's time",
            "until the owner's look after the run (the window) each such subaccount stays idle: no \
             program or API client connects to it, a read-only one included",
            "from the check on it also stays empty, holding no position and no open order, TWAP or \
             stop order",
            "A run that arms (stage one with --arm, or the place stages) goes through a SOCKS5 \
             proxy (--socks5) whose connections to QFEX leave from a host the owner controls, \
             other than the probe's",
            "the owner stops the proxy there (for an SSH tunnel, whose SOCKS port is on the \
             probe's host, the tunnel's session on the far host, not only its client) and starts \
             it again, before the hand actions",
            "After a run that armed with no such proxy, no hand action follows, and the window \
             stays open, each such subaccount empty and idle, until a decision record decides",
            "once those cancels are seen ended and at least 60 s after the last app session since \
             the run closed",
            "the probe's read, one run that only holds (--hold-secs 5, with neither --arm nor \
             --place-stages)",
            "for which the window's first step holds and the hand actions stand for its clearing \
             and check, and which is no run for the hand actions or for what would show decision \
             0159 wrong",
            "at each such subaccount's history since the check's time",
            "a transfer, deposit or withdrawal, no further run is made until a decision record \
             decides",
            "(decision 0146 item 3, as decision 0159 item 8 reads it): the owner's steps of \
             decision 0159 items 2 to 5 above, and, in place of decision 0146 item 3's assertion,",
            "A run that only holds made as decision 0159 item 5's read measures no liveness, and \
             its report is not committed",
            "--socks5 <HOST:PORT> connect through this SOCKS5 proxy (default: directly); a run \
             that arms goes through one whose connections to QFEX leave from a host the owner \
             controls, other than the probe's (decision 0159 item 5)",
            &format!(
                "--sole-trader required: the owner's declaration of {DECLARED}, as decision 0159 \
                 item 6 reads the flag (decision 0148 item 7)"
            ),
        ],
    );
    holds_none("--help", &usage, &OLD);
    holds_none(
        "--help",
        &usage,
        &[
            "a movement of funds",
            "nothing connects to it",
            "after that check",
            "stays empty and idle:",
        ],
    );
}

#[test]
fn every_condition_a_run_states_is_decision_0159s() {
    assert_eq!(hold::CONDITIONS[0], CONDITION);
    assert!(report::ACCOUNTS_NOTE.contains(CONDITION));
    assert!(report::ACCOUNTS_NOTE.ends_with("What the reads show covers the named accounts alone"));
    holds_all(
        "CONDITION",
        CONDITION,
        &[
            "stops every client of every account of the user",
            "clears every account of the user",
            "none holds a position or an open order, TWAP or stop order on any market",
            "nothing is pending into or out of a subaccount the configuration does not name",
            "then closes the app session of that check and starts the run at least one declared \
             rate window after it closed (the check's time)",
            "each such subaccount holds no position and no open order, TWAP or stop order from the \
             check on",
            "no program or API client connects to it, a read-only one included",
            "no transfer, deposit or withdrawal moves funds into or out of it",
            "no app session acts on it but that clearing",
            "no client but the probe connects to any account of the user",
            "the owner opens app sessions only for these steps",
            "a run that arms goes through a SOCKS5 proxy whose connections to QFEX leave from a \
             host the owner controls, other than the probe's, and which the owner restarts there \
             after the run",
            "no hand action following a run that armed with no such proxy, after which each such \
             subaccount stays empty and idle until a decision record decides",
            "after any other run the owner makes the hand actions, the probe's read where decision \
             0159 item 5 asks for one",
            "that look at each such subaccount's history since the check's time",
        ],
    );
    holds_none(
        "CONDITION",
        CONDITION,
        &[
            "nothing connects to it",
            "nothing acts on it",
            "after that check",
        ],
    );
    holds_all(
        "hold::CONDITIONS[1]",
        hold::CONDITIONS[1],
        &[
            "nothing but the probe connects to or trades on any account of the user",
            "(decision 0159 item 8, in place of decision 0146 item 3's assertion)",
        ],
    );
    holds_none(
        "hold::CONDITIONS[1]",
        hold::CONDITIONS[1],
        &["as the owner asserts"],
    );
    for (name, text) in [
        ("taker::UNCHECKED", taker::UNCHECKED),
        ("report::PLACES_NOT_MEASURED", report::PLACES_NOT_MEASURED),
    ] {
        holds_all(name, text, &[DECLARED]);
        holds_all(
            name,
            text,
            &[
                "as decision 0159 item 6 reads the flag (decision 0148 item 7)",
                "the restart of the proxy the run went through",
                "the hand actions, the probe's read and the look at each subaccount the \
                 configuration does not name (decision 0159 item 5)",
                "no read shows which account a fill traded with",
            ],
        );
    }
    holds_all(
        "DECLARED",
        DECLARED,
        &[
            "named or not",
            "each such subaccount idle and, from that check on, empty",
            "pending into or out of a subaccount the configuration does not name let settle",
            "with nothing pending into or out of such a subaccount at that check",
            "the app session of that check closed, and the run started at least one declared rate \
             window after it closed",
            "app sessions opened only for the owner's steps before and after the run",
        ],
    );
    holds_none(
        "DECLARED",
        DECLARED,
        &["empty and idle", "after that check"],
    );
    assert!(!DECLARED.chars().any(|c| c.is_ascii_digit()), "{DECLARED}");
    holds_all(
        "report::STAGE_ONE_NOT_MEASURED",
        report::STAGE_ONE_NOT_MEASURED,
        &[
            "Not checked by the probe: the conditions of the run of decision 0159 items 2 to 5",
            "the restart of the SOCKS5 proxy a run that arms goes through, the hand actions, the \
             probe's read and that look",
        ],
    );
    holds_none(
        "report::STAGE_ONE_NOT_MEASURED",
        report::STAGE_ONE_NOT_MEASURED,
        &["--sole-trader"],
    );
    // No text says whether a subaccount the configuration does not name exists (decision 0159
    // item 1).
    for (name, text) in [
        ("report::ACCOUNTS_NOTE", report::ACCOUNTS_NOTE),
        ("hold::CONDITIONS[0]", hold::CONDITIONS[0]),
        ("hold::CONDITIONS[1]", hold::CONDITIONS[1]),
        (
            "report::STAGE_ONE_NOT_MEASURED",
            report::STAGE_ONE_NOT_MEASURED,
        ),
        ("report::PLACES_NOT_MEASURED", report::PLACES_NOT_MEASURED),
        ("taker::UNCHECKED", taker::UNCHECKED),
    ] {
        holds_none(name, text, &OLD);
        holds_none(name, text, &["the user has"]);
    }
}
