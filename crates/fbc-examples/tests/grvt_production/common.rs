//! What the tests of the GRVT samples share: the synthetic credentials of `fixtures/grvt/signing/`, a
//! directory and a terminal of the test's own, and what no text of a run may hold.

use std::cell::RefCell;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};

use fbc_journal::{JournalReader, Record};
use serde_json::Value;
use tokio::sync::Notify;

use crate::auth_grvt::{KEY_VAR, SIGNING_VAR, SUB_VAR};
use crate::venue::{ACCOUNT_ID, COOKIE};

pub const API_KEY: &str = "synthetic-api-key";
pub const SUB_ACCOUNT: &str = "1234567890123456";

/// A header of `fixtures/grvt/signing/orders.tsv`: the synthetic key and its address.
pub fn header(name: &str) -> String {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/grvt/signing/orders.tsv"
    );
    let text = std::fs::read_to_string(path).expect("orders.tsv");
    let name = format!("# {name}: ");
    let line = text.lines().find_map(|l| l.strip_prefix(&name));
    line.expect("a header").to_owned()
}

pub fn environment(var: &str) -> Option<String> {
    Some(match var {
        KEY_VAR => API_KEY.to_owned(),
        SIGNING_VAR => header("private_key"),
        SUB_VAR => SUB_ACCOUNT.to_owned(),
        _ => return None,
    })
}

/// A directory of this test's own, removed at its end.
pub struct Dir(pub PathBuf);

impl Dir {
    pub fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("fbc-grvt-{}-{n}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&dir).expect("a directory");
        Dir(dir)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The terminal: what was written, and Ctrl-C once `press` was.
pub struct Terminal {
    pub text: Rc<RefCell<String>>,
    pub press: Option<&'static str>,
    pub pressed: Rc<Notify>,
}

impl Write for Terminal {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let mut text = self.text.borrow_mut();
        text.push_str(std::str::from_utf8(bytes).expect("text"));
        if self.press.is_some_and(|press| text.contains(press)) {
            self.press = None;
            self.pressed.notify_one();
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub fn client_id(place: &Value) -> String {
    let id = &place["params"]["order"]["metadata"]["client_order_id"];
    id.as_str().expect("a client id").to_owned()
}

/// No credential, cookie, account id or address is in `text`.
pub fn no_secret(name: &str, text: &str) {
    let bare = |hex: String| hex.trim_start_matches("0x").to_lowercase();
    let lower = text.to_lowercase();
    for secret in [
        API_KEY.to_owned(),
        bare(header("private_key")),
        bare(header("address")),
        SUB_ACCOUNT.to_owned(),
        COOKIE.trim_start_matches("gravity=").to_owned(),
        "gravity=".to_owned(),
        ACCOUNT_ID.to_owned(),
    ] {
        assert!(!lower.contains(&secret), "{name} holds {secret}:\n{text}");
    }
}

/// `text` without its times, any of which may be a price of the run's by chance: each number before "ms" in a
/// report, each member named as one in the evidence.
pub fn without_times(text: &str) -> String {
    let mut kept = String::new();
    let time = |line: &&str| line.contains("_ms\"") || line.contains("_ms_");
    for line in text.lines().filter(|line| !time(line)) {
        let words: Vec<&str> = line.split(' ').collect();
        for (i, word) in words.iter().enumerate() {
            if !words.get(i + 1).is_some_and(|next| next.starts_with("ms")) {
                kept.push_str(word);
                kept.push(' ');
            }
        }
        kept.push('\n');
    }
    kept
}

/// The journal holds no credential: neither what it wrote as it stands, nor any frame read back.
pub fn journal_is_clean(root: &Path) {
    let reader = JournalReader::open(root, 0).expect("a journal");
    for record in reader {
        let bytes = match record.expect("a record") {
            Record::Outbound { frame, .. } => frame.bytes().to_vec(),
            Record::Inbound { bytes, .. } => bytes.0,
            _ => continue,
        };
        no_secret("the journal", &String::from_utf8_lossy(&bytes));
    }
}
