//! What the run found, as lines on the terminal and as `report.md`. Neither shows an id, an
//! address, a key, a price, a size or an amount: a line says what was seen, how many and how long.

use std::collections::BTreeMap;
use std::fmt::Arguments;
use std::fmt::Write as _;
use std::time::Duration;

use crate::testnet::Lines;

/// What a step came to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Came {
    Ok,
    Failed(String),
    NotRun(String),
}

/// How long one list took to agree with the stream, over the run.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Lag {
    /// The comparisons it agreed in.
    pub agreed: u32,
    /// Those it did not agree in within the wait.
    pub never: u32,
    /// The longest one was behind, which may have gone on when it did not agree.
    pub longest: Duration,
}

/// One step's facts and outcome.
#[derive(Clone, Debug)]
struct Step {
    name: &'static str,
    facts: Vec<String>,
    came: Option<Came>,
}

/// The report, written as the run goes.
pub struct Report {
    lines: Lines,
    steps: Vec<Step>,
    pub lags: BTreeMap<&'static str, Lag>,
    /// What is left for the owner to do.
    pub owner: Vec<String>,
    /// Why the steps ended before their last, when the run was asked to Stop.
    pub early: Option<String>,
}

impl Report {
    pub fn new(lines: Lines) -> Report {
        Report {
            lines,
            steps: Vec::new(),
            lags: BTreeMap::new(),
            owner: Vec::new(),
            early: None,
        }
    }

    pub fn begin(&mut self, name: &'static str) {
        self.lines.line(format_args!("BEGIN {name}"));
        self.steps.push(Step {
            name,
            facts: Vec::new(),
            came: None,
        });
    }

    /// Something the current step found.
    pub fn fact(&mut self, what: Arguments<'_>) {
        self.lines.line(format_args!("FACT {what}"));
        if let Some(step) = self.steps.last_mut() {
            step.facts.push(what.to_string());
        }
    }

    /// The current step's outcome. The first failure stands, and what ended the step after it is
    /// told beside it.
    pub fn end(&mut self, came: Came) {
        let Some(step) = self.steps.last_mut() else {
            return;
        };
        match (&step.came, came) {
            (Some(Came::Failed(_)), Came::Failed(why)) => {
                self.lines.line(format_args!("PROBLEM {why}"));
                step.facts.push(format!("then the steps ended: {why}"));
            }
            (Some(Came::Failed(_)), _) => {}
            (_, came) => step.came = Some(came),
        }
        let ms = self.lines.t0.elapsed().as_millis();
        let name = step.name;
        match step.came.as_ref().expect("set above") {
            Came::Ok => self.lines.line(format_args!("OK {name} +{ms}ms")),
            Came::Failed(why) => self
                .lines
                .line(format_args!("FAILED {name} +{ms}ms: {why}")),
            Came::NotRun(why) => self.lines.line(format_args!("NOT RUN {name}: {why}")),
        }
    }

    /// The current step failed, and goes on.
    pub fn fail(&mut self, why: String) {
        self.lines.line(format_args!("PROBLEM {why}"));
        if let Some(step) = self.steps.last_mut()
            && !matches!(step.came, Some(Came::Failed(_)))
        {
            step.came = Some(Came::Failed(why));
        }
    }

    /// Something for the owner to do.
    pub fn owner(&mut self, what: Arguments<'_>) {
        self.lines.line(format_args!("OWNER {what}"));
        self.owner.push(what.to_string());
    }

    /// Something for the terminal alone.
    pub fn line(&self, what: Arguments<'_>) {
        self.lines.line(what);
    }

    /// One comparison's result for `list`: how long it took to agree, or that it did not.
    pub fn lag(&mut self, list: &'static str, took: Option<Duration>) {
        let lag = self.lags.entry(list).or_default();
        match took {
            Some(took) => {
                lag.agreed += 1;
                lag.longest = lag.longest.max(took);
            }
            None => lag.never += 1,
        }
    }

    /// The comparison for `list` that ran past the wait, having taken `took` or longer.
    pub fn missed(&mut self, list: &'static str, took: Duration) {
        let lag = self.lags.entry(list).or_default();
        lag.never += 1;
        lag.longest = lag.longest.max(took);
    }

    /// Whether every step ran and ended well.
    pub fn ok(&self) -> bool {
        let bad = |s: &Step| matches!(s.came, Some(Came::Failed(_)) | None);
        self.early.is_none() && !self.steps.iter().any(bad)
    }

    /// The report as Markdown, titled `program`, under `head`'s lines.
    pub fn markdown(&self, program: &str, head: &[String]) -> String {
        let mut out = format!("# {program}\n\n");
        for line in head {
            let _ = writeln!(out, "- {line}");
        }
        let all = match &self.early {
            Some(why) => format!("**the steps ended early: {why}**"),
            None if self.ok() => "every step ended well".to_owned(),
            None => "**not every step ended well**".to_owned(),
        };
        let _ = writeln!(out, "- {all}\n\n## Steps\n");
        for step in &self.steps {
            let came = match &step.came {
                Some(Came::Ok) => "ok".to_owned(),
                Some(Came::Failed(why)) => format!("FAILED: {why}"),
                Some(Came::NotRun(why)) => format!("not run: {why}"),
                None => "did not end".to_owned(),
            };
            let _ = writeln!(out, "### {}\n\n{came}\n", step.name);
            for fact in &step.facts {
                let _ = writeln!(out, "- {fact}");
            }
            if !step.facts.is_empty() {
                out.push('\n');
            }
        }
        out.push_str(
            "## How far the account's lists lag the stream\n\n\
             Timed from the answer that changed them to the first reading that agreed; 0 ms: \
             no reading was behind.\n\n\
             | List | Agreed | Did not agree in time | Longest behind |\n| --- | --- | --- | --- |\n",
        );
        for (list, lag) in &self.lags {
            let _ = writeln!(
                out,
                "| {list} | {} | {} | {} ms |",
                lag.agreed,
                lag.never,
                lag.longest.as_millis()
            );
        }
        out.push_str("\n## Left for the owner\n\n");
        for line in &self.owner {
            let _ = writeln!(out, "- {line}");
        }
        out
    }
}
