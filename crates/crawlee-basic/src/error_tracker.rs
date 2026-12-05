//! Groups errors into a summary (`ErrorTracker` of Crawlee for JS): where they happened, their
//! codes, names and messages, with dynamic parts of similar messages merged into `_`.

use parking_lot::Mutex;
use serde_json::{Map, Value};

/// What an [`ErrorTracker`] groups errors by (`ErrorTrackerOptions`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ErrorTrackerOptions {
    /// Group by the error's code: the kind of an I/O error in its chain, such as
    /// `ConnectionRefused` (Node's `code`, such as `ECONNREFUSED`).
    pub show_error_code: bool,
    /// Group by the error's name.
    pub show_error_name: bool,
    /// Group by where the error was created: the first location of its backtrace outside of the
    /// Rust standard library and the crates of the Cargo registry (JS skips `node_modules`).
    /// Backtraces are captured with `RUST_BACKTRACE` or `RUST_LIB_BACKTRACE` set.
    pub show_stack_trace: bool,
    /// Group by the whole backtrace instead of its first location.
    pub show_full_stack: bool,
    /// Group by the message, similar messages merged.
    pub show_error_message: bool,
    /// Group by the whole message instead of its first line.
    pub show_full_message: bool,
    /// Save a snapshot of the page of the first error of each group (`saveErrorSnapshots`).
    pub save_error_snapshots: bool,
}

impl Default for ErrorTrackerOptions {
    fn default() -> Self {
        ErrorTrackerOptions {
            show_error_code: true,
            show_error_name: true,
            show_stack_trace: true,
            show_full_stack: false,
            show_error_message: true,
            show_full_message: false,
            save_error_snapshots: false,
        }
    }
}

/// Tracks errors and summarizes where they happened, their codes, names and messages. Similar
/// messages, such as `Timeout after 1200 ms` and `Timeout after 800 ms`, are merged into one
/// group with a placeholder: `Timeout after _ ms`.
///
/// The groups form a tree, by stack location, code, name and message (each level only when its
/// option is on). Its leaves have a `count`, and `firstErrorHtmlUrl` when a snapshot was saved.
/// An error's causes (its [`chain`](anyhow::Error::chain)) are tracked as errors of their own,
/// as JS tracks an error's `cause`.
///
/// ```
/// use crawlee_basic::ErrorTracker;
///
/// let tracker = ErrorTracker::default();
/// for millis in [1200, 800] {
///     tracker.add(&anyhow::anyhow!("Timeout after {millis} ms"));
/// }
/// assert_eq!(tracker.total(), 2);
/// assert_eq!(tracker.unique_error_count(), 1);
/// let [(count, path)] = &tracker.most_popular_errors(1)[..] else { unreachable!() };
/// assert_eq!((*count, path.last().unwrap().as_str()), (2, "Timeout after _ ms"));
/// ```
#[derive(Debug, Default)]
pub struct ErrorTracker {
    options: ErrorTrackerOptions,
    state: Mutex<TrackerState>,
}

#[derive(Debug, Default)]
struct TrackerState {
    result: Map<String, Value>,
    total: u64,
}

/// What the tracker reads of one error of a chain (`ErrnoException`).
struct ErrorInfo {
    message: String,
    code: Option<String>,
    stack: Option<String>,
}

impl ErrorInfo {
    /// The error and its causes, outermost first. Only the outermost has a backtrace: the causes
    /// of an `anyhow::Error` share it.
    fn chain(error: &anyhow::Error) -> Vec<ErrorInfo> {
        let backtrace = error.backtrace();
        let stack =
            matches!(backtrace.status(), std::backtrace::BacktraceStatus::Captured).then(|| backtrace.to_string());
        error
            .chain()
            .enumerate()
            .map(|(index, cause)| ErrorInfo {
                message: match cause.to_string() {
                    // As JS describes an error without a message.
                    message if message.is_empty() => {
                        format!("Unknown error message. Received non-error object: {cause:?}")
                    }
                    message => message,
                },
                code: cause.downcast_ref::<std::io::Error>().map(|err| format!("{:?}", err.kind())),
                stack: if index == 0 { stack.clone() } else { None },
            })
            .collect()
    }
}

/// The path of the location of a backtrace line (`at src/main.rs:10:5`).
fn frame_location(line: &str) -> Option<&str> {
    line.strip_prefix("at ")
}

/// Code of the standard library or of a dependency (JS skips `node:` and `node_modules`).
fn is_library_location(path: &str) -> bool {
    path.starts_with("/rustc/")
        || path.contains("/.cargo/registry/")
        || path.contains("\\.cargo\\registry\\")
        || path.contains("/.cargo/git/")
        || path.contains("\\.cargo\\git\\")
}

/// The stack level's key (`getStackTraceGroup`): the first location outside of libraries, or the
/// whole backtrace with `full`.
fn stack_key(stack: Option<&str>, full: bool) -> String {
    let lines: Vec<&str> = stack.map(|stack| stack.lines().map(str::trim).collect()).unwrap_or_default();
    let Some(start) = lines.iter().position(|line| frame_location(line).is_some()) else {
        return "missing stack trace".to_owned();
    };
    let frames = &lines[start..];
    let key = if full {
        frames.join("\n")
    } else {
        let mut locations = frames.iter().filter_map(|line| frame_location(line));
        let first = locations.clone().next().unwrap_or_default();
        locations.find(|path| !is_library_location(path)).unwrap_or(first).to_owned()
    };
    if key.is_empty() { "missing stack trace".to_owned() } else { key }
}

/// The longest run of words `a` and `b` share: its length and where it starts in each.
fn biggest_word_intersection(a: &[&str], b: &[&str]) -> (usize, usize, usize) {
    let (mut max_streak, mut a_start, mut b_start) = (0, 0, 0);
    for a_index in 0..a.len() {
        for b_index in (0..b.len()).filter(|&b_index| b[b_index] == a[a_index]) {
            let streak = a[a_index..].iter().zip(&b[b_index..]).take_while(|(x, y)| x == y).count();
            if streak > max_streak {
                (max_streak, a_start, b_start) = (streak, a_index, b_index);
            }
        }
    }
    (max_streak, a_start, b_start)
}

/// The words `a` and `b` share, with `_` for each run of words that differ.
fn calculate_placeholder(a: &[&str], b: &[&str]) -> Vec<String> {
    let (streak, a_start, b_start) = biggest_word_intersection(a, b);
    if streak == 0 {
        return vec!["_".to_owned()];
    }
    let mut output = Vec::new();
    if a_start != 0 || b_start != 0 {
        output.extend(calculate_placeholder(&a[..a_start], &b[..b_start]));
    }
    output.extend(a[a_start..a_start + streak].iter().map(|word| (*word).to_owned()));
    let (a_rest, b_rest) = (&a[a_start + streak..], &b[b_start + streak..]);
    if !a_rest.is_empty() || !b_rest.is_empty() {
        output.extend(calculate_placeholder(a_rest, b_rest));
    }
    output
}

/// The placeholder of two messages, `_` when they have too little in common to be one group.
fn merged_message(a: &str, b: &str) -> Option<String> {
    let a: Vec<&str> = a.split(' ').collect();
    let b: Vec<&str> = b.split(' ').collect();
    let output = calculate_placeholder(&a, &b);
    // Not too general: at least half of it must be words.
    let placeholders = output.iter().filter(|word| *word == "_").count();
    if placeholders * 2 >= output.len() {
        return None;
    }
    Some(output.join(" "))
}

fn leaf_count(group: Option<&Value>) -> u64 {
    group.and_then(Value::as_object).map_or(0, count_of)
}

fn count_of(group: &Map<String, Value>) -> u64 {
    group.get("count").and_then(Value::as_u64).unwrap_or(0)
}

/// Merges the new message `a` into `b` (which may have placeholders already), when they are
/// similar enough (`mergeMessages`): both groups are replaced by one of the placeholder.
fn merge_messages(a: &str, b: &str, storage: &mut Map<String, Value>) -> Option<String> {
    let placeholder = merged_message(a, b)?;
    let mut count = leaf_count(storage.get(a)) + leaf_count(storage.get(b));
    storage.shift_remove(a);
    storage.shift_remove(b);
    // JS overwrites a third group that already had the placeholder, losing its count.
    count += leaf_count(storage.get(&placeholder));
    storage.shift_remove(&placeholder);
    storage.insert(placeholder.clone(), serde_json::json!({ "count": count }));
    Some(placeholder)
}

/// The group under `key`, created empty when missing.
fn child<'a>(storage: &'a mut Map<String, Value>, key: &str) -> &'a mut Map<String, Value> {
    let group = storage.entry(key).or_insert_with(|| Value::Object(Map::new()));
    if !group.is_object() {
        *group = Value::Object(Map::new());
    }
    group.as_object_mut().expect("an object")
}

/// The message level's key (`getErrorMessageGroup`): a new message is merged into the first
/// group it is similar to.
fn message_key(message: &str, storage: &mut Map<String, Value>, full: bool) -> String {
    let message = if full { message } else { message.split('\n').next().unwrap_or_default() };
    if storage.contains_key(message) {
        return message.to_owned();
    }
    storage.insert(message.to_owned(), serde_json::json!({ "count": 0 }));
    let existing: Vec<String> = storage.keys().filter(|key| *key != message).cloned().collect();
    existing.iter().find_map(|other| merge_messages(message, other, storage)).unwrap_or_else(|| message.to_owned())
}

/// Visits the leaves of the tree with their paths.
fn visit_leaves(group: &Map<String, Value>, path: &mut Vec<String>, visit: &mut impl FnMut(u64, &[String])) {
    if group.contains_key("count") {
        visit(count_of(group), path);
        return;
    }
    for (key, child) in group {
        if let Value::Object(child) = child {
            path.push(key.clone());
            visit_leaves(child, path, visit);
            path.pop();
        }
    }
}

impl ErrorTracker {
    pub fn new(options: ErrorTrackerOptions) -> Self {
        ErrorTracker { options, state: Mutex::default() }
    }

    pub fn options(&self) -> &ErrorTrackerOptions {
        &self.options
    }

    /// The tree of groups (`result`), a copy.
    pub fn result(&self) -> Map<String, Value> {
        self.state.lock().result.clone()
    }

    /// Errors tracked, each cause and each repetition included (`total`).
    pub fn total(&self) -> u64 {
        self.state.lock().total
    }

    /// Tracks `error` and each of its causes (`add`).
    pub fn add(&self, error: &anyhow::Error) {
        self.add_first(error);
    }

    /// Tracks `error` and its causes, and returns the path of the group of `error` itself when
    /// it is the first of it, which is when a snapshot is taken (`addAsync`).
    pub(crate) fn add_first(&self, error: &anyhow::Error) -> Option<Vec<String>> {
        let mut state = self.state.lock();
        let mut first = None;
        for (index, info) in ErrorInfo::chain(error).iter().enumerate() {
            state.total += 1;
            let (path, count) = self.update_group(&mut state.result, info);
            if index == 0 && count == 1 {
                first = Some(path);
            }
        }
        first
    }

    /// Counts `info` in its group (`#updateGroup`); returns the group's path and new count.
    fn update_group(&self, result: &mut Map<String, Value>, info: &ErrorInfo) -> (Vec<String>, u64) {
        let options = &self.options;
        let mut path = Vec::new();
        let mut group = result;
        if options.show_stack_trace {
            let key = stack_key(info.stack.as_deref(), options.show_full_stack);
            group = child(group, &key);
            path.push(key);
        }
        if options.show_error_code {
            let key = info.code.clone().unwrap_or_else(|| "missing error code".to_owned());
            group = child(group, &key);
            path.push(key);
        }
        if options.show_error_name {
            group = child(group, "Error");
            path.push("Error".to_owned());
        }
        if options.show_error_message {
            let key = message_key(&info.message, group, options.show_full_message);
            group = child(group, &key);
            path.push(key);
        }
        let count = count_of(group) + 1;
        group.insert("count".to_owned(), Value::from(count));
        (path, count)
    }

    /// Records where the snapshot of the first error of the group at `path` was saved. A group
    /// merged into another since is gone, and so is its snapshot, as in JS.
    pub(crate) fn set_first_error_snapshot(&self, path: &[String], html_url: String) {
        let mut state = self.state.lock();
        let mut group = &mut state.result;
        for key in path {
            match group.get_mut(key) {
                Some(Value::Object(next)) => group = next,
                _ => return,
            }
        }
        group.insert("firstErrorHtmlUrl".to_owned(), Value::from(html_url));
    }

    /// The number of groups (`getUniqueErrorCount`).
    pub fn unique_error_count(&self) -> usize {
        let mut count = 0;
        visit_leaves(&self.state.lock().result, &mut Vec::new(), &mut |_, _| count += 1);
        count
    }

    /// The `count` largest groups, largest first, with their paths in the tree
    /// (`getMostPopularErrors`).
    pub fn most_popular_errors(&self, count: usize) -> Vec<(u64, Vec<String>)> {
        let mut groups = Vec::new();
        visit_leaves(&self.state.lock().result, &mut Vec::new(), &mut |n, path| groups.push((n, path.to_vec())));
        groups.sort_by_key(|group| std::cmp::Reverse(group.0));
        groups.truncate(count);
        groups
    }

    /// Forgets every error (`reset`). JS keeps its `total`, which then counts errors no group
    /// holds anymore; it starts over here.
    pub fn reset(&self) {
        *self.state.lock() = TrackerState::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Without the stack level, which depends on `RUST_BACKTRACE`.
    fn tracker() -> ErrorTracker {
        ErrorTracker::new(ErrorTrackerOptions { show_stack_trace: false, ..Default::default() })
    }

    fn leaf<'a>(tracker: &ErrorTracker, result: &'a Value, path: &[&str]) -> &'a Value {
        assert!(!tracker.options().show_stack_trace);
        path.iter().fold(result, |group, key| &group[*key])
    }

    #[test]
    fn similar_messages_merge_into_a_placeholder() {
        let tracker = tracker();
        for message in
            ["Timeout after 1200 ms", "Timeout after 800 ms", "Request blocked - got 403", "Timeout after 5 ms"]
        {
            tracker.add(&anyhow::anyhow!("{message}"));
        }
        assert_eq!(
            Value::Object(tracker.result()),
            json!({ "missing error code": { "Error": {
                "Timeout after _ ms": { "count": 3 },
                "Request blocked - got 403": { "count": 1 },
            } } })
        );
        assert_eq!(tracker.total(), 4);
        assert_eq!(tracker.unique_error_count(), 2);
        assert_eq!(tracker.most_popular_errors(1)[0].0, 3);
    }

    #[test]
    fn messages_with_little_in_common_stay_apart() {
        assert_eq!(merged_message("a b c d", "a x y z"), None, "one word of four");
        assert_eq!(merged_message("a b", "a c").as_deref(), None, "half placeholders is too general");
        assert_eq!(merged_message("a b c", "a d c").as_deref(), Some("a _ c"));
        assert_eq!(merged_message("x a b c", "a b c y").as_deref(), Some("_ a b c _"));
    }

    #[test]
    fn causes_count_as_errors_of_their_own_with_codes() {
        let tracker = tracker();
        let io = std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "refused");
        tracker.add(&anyhow::Error::new(io).context("fetching the page"));
        let result = Value::Object(tracker.result());
        assert_eq!(leaf(&tracker, &result, &["missing error code", "Error", "fetching the page"])["count"], 1);
        assert_eq!(leaf(&tracker, &result, &["ConnectionRefused", "Error", "refused"])["count"], 1);
        assert_eq!(tracker.total(), 2);
    }

    #[test]
    fn only_the_first_line_of_a_message_counts_by_default() {
        let tracker = tracker();
        assert!(tracker.add_first(&anyhow::anyhow!("failed\nat line 1")).is_some());
        assert!(tracker.add_first(&anyhow::anyhow!("failed\nat line 2")).is_none(), "the same group");
        let full = ErrorTracker::new(ErrorTrackerOptions { show_full_message: true, ..*tracker.options() });
        full.add(&anyhow::anyhow!("failed\nat line 1"));
        full.add(&anyhow::anyhow!("other\nfailure"));
        assert_eq!(full.unique_error_count(), 2);
    }

    #[test]
    fn levels_can_be_left_out() {
        let tracker = ErrorTracker::new(ErrorTrackerOptions {
            show_stack_trace: false,
            show_error_code: false,
            show_error_message: false,
            ..Default::default()
        });
        tracker.add(&anyhow::anyhow!("one"));
        tracker.add(&anyhow::anyhow!("two"));
        assert_eq!(Value::Object(tracker.result()), json!({ "Error": { "count": 2 } }));
    }

    #[test]
    fn snapshots_go_to_the_group_of_the_first_error() {
        let tracker = tracker();
        let path = tracker.add_first(&anyhow::anyhow!("boom")).unwrap();
        tracker.set_first_error_snapshot(&path, "https://store/snapshot.html".to_owned());
        tracker.add(&anyhow::anyhow!("boom"));
        let result = Value::Object(tracker.result());
        assert_eq!(
            leaf(&tracker, &result, &["missing error code", "Error", "boom"]),
            &json!({ "count": 2, "firstErrorHtmlUrl": "https://store/snapshot.html" })
        );
        assert_eq!(tracker.unique_error_count(), 1);
        tracker.reset();
        assert_eq!((tracker.total(), tracker.unique_error_count()), (0, 0));
    }

    #[test]
    fn the_stack_level_is_where_the_error_was_created() {
        let backtrace = "   0: anyhow::error::<impl anyhow::Error>::msg
             at /home/u/.cargo/registry/src/index.crates.io-1/anyhow-1.0.98/src/error.rs:83:36
   1: my_crawler::handle::{{closure}}
             at ./src/main.rs:10:5
   2: std::rt::lang_start
             at /rustc/abc/library/std/src/rt.rs:1:1";
        assert_eq!(stack_key(Some(backtrace), false), "./src/main.rs:10:5");
        assert!(stack_key(Some(backtrace), true).starts_with("at /home/u/.cargo/registry/"));
        assert_eq!(stack_key(Some("disabled backtrace"), false), "missing stack trace");
        assert_eq!(stack_key(None, false), "missing stack trace");
    }
}
