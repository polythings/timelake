//! What another reader of these rules looked for: failures that pass, answers of the store that get lost, processes that
//! end or work at the same time, and rows that nobody can look at any more.

use super::kinds::{Kind, Row};
use super::limits::row;
use super::*;

/// What becomes of the next request that stores a state or a file with rows.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Next {
    Fine,
    /// Not stored, and an error.
    Fails,
    /// Stored, and an error.
    Lost,
    /// Stored, and the store's client asks once more: it is there already.
    Again,
    /// Stored, and nothing comes back until the test says so.
    Held,
}

#[derive(Debug)]
struct Store {
    objects: Arc<InMemory>,
    state: Mutex<Next>,
    rows: Mutex<Next>,
    held: tokio::sync::Notify,
    go_on: tokio::sync::Notify,
    /// Lets another process go on before some of the requests.
    pauses: Mutex<Option<StdRng>>,
}

impl Store {
    async fn pause(&self) {
        let times = self.pauses.lock().unwrap().as_mut().map_or(0, |rng| rng.random_range(0..6));
        for _ in 0..times {
            tokio::task::yield_now().await;
        }
    }
}

impl fmt::Display for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "store")
    }
}

#[async_trait]
impl ObjectStore for Store {
    async fn put_opts(&self, path: &Path, payload: PutPayload, options: PutOptions) -> StoreResult<PutResult> {
        self.pause().await;
        let of = if path.as_ref().contains("/rows/") { &self.rows } else { &self.state };
        let next = std::mem::replace(&mut *of.lock().unwrap(), Next::Fine);
        if next == Next::Fails {
            return Err(no_answer());
        }
        let stored = self.objects.put_opts(path, payload, options).await?;
        match next {
            Next::Lost => Err(no_answer()),
            Next::Again => {
                Err(object_store::Error::AlreadyExists { path: path.to_string(), source: "a second request".into() })
            }
            Next::Held => {
                self.held.notify_one();
                self.go_on.notified().await;
                Ok(stored)
            }
            _ => Ok(stored),
        }
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.objects.put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> StoreResult<GetResult> {
        self.pause().await;
        self.objects.get_opts(path, options).await
    }

    fn delete_stream(&self, paths: BoxStream<'static, StoreResult<Path>>) -> BoxStream<'static, StoreResult<Path>> {
        self.objects.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.objects.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        self.pause().await;
        self.objects.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> StoreResult<()> {
        self.objects.copy_opts(from, to, options).await
    }
}

/// Every event with all its columns but its number.
#[derive(Debug, Default)]
struct All(Mutex<HashSet<String>>, Mutex<Vec<String>>);

#[async_trait]
impl EventLog for All {
    async fn append(&self, id: &str, rows: &[RecordBatch]) -> Result<bool, AppendError> {
        if !self.0.lock().unwrap().insert(id.into()) {
            return Ok(false);
        }
        for rows in rows {
            for line in crate::decode::json_lines(rows).unwrap().lines() {
                let mut event: BTreeMap<String, serde_json::Value> = serde_json::from_str(line).unwrap();
                event.remove("seq");
                self.1.lock().unwrap().push(serde_json::to_string(&event).unwrap());
            }
        }
        Ok(true)
    }
}

impl All {
    fn sorted(&self) -> Vec<String> {
        let mut events = self.1.lock().unwrap().clone();
        events.sort();
        events
    }
}

/// Processes with one state.
struct World {
    store: Arc<Store>,
    log: Arc<All>,
    id: String,
}

impl World {
    fn new(kind: &Kind) -> Self {
        let store = Store {
            objects: Arc::default(),
            state: Mutex::new(Next::Fine),
            rows: Mutex::new(Next::Fine),
            held: tokio::sync::Notify::new(),
            go_on: tokio::sync::Notify::new(),
            pauses: Mutex::default(),
        };
        Self { store: Arc::new(store), log: Arc::default(), id: kind.table.metadata().uuid().to_string() }
    }

    fn journal(&self) -> Journal {
        Journal::new(self.store.clone(), Path::from("rules"), self.id.clone(), self.log.clone(), Arc::default())
    }

    async fn files(&self) -> usize {
        let files: Vec<_> = self.store.objects.list(None).collect().await;
        files.iter().filter(|file| file.as_ref().unwrap().location.as_ref().contains("/rows/")).count()
    }
}

/// Looks as a pipeline does: until there is an answer. Then the events go out.
async fn look(kind: &Kind, journal: &Journal, rows: &[Row], second: i64) {
    let rows = kind.batch(rows);
    for _ in 0..500 {
        let looked = kind.rules.look(journal, WHOLE, &rows, &["b".into()], START + second * SECOND).await;
        if matches!(looked, Ok(Looked::Stored { .. })) {
            journal.publish(WHOLE).await.unwrap();
            return;
        }
    }
    panic!("no answer in 500 looks");
}

fn fail(kind: &Kind, rule: usize, times: u32) {
    kind.rules.in_force().readings[rule].failures.store(times, Ordering::SeqCst);
}

const HIGH: &str = "{name: high, range: {column: value, max: 80}}";

async fn left(journal: &Journal) -> usize {
    let known = journal.read(WHOLE).await.unwrap();
    let left = known.state.whole.count_skipped();
    journal.keep(WHOLE, known);
    left
}

/// The state with a failed commit is stored, whatever its process hears of that.
#[tokio::test]
async fn a_failed_commit_survives_an_unknown_outcome() {
    let mut wrong = vec![];
    for of_rows in [false, true] {
        for next in [Next::Fine, Next::Fails, Next::Lost, Next::Again] {
            if of_rows && next == Next::Again {
                continue;
            }
            let kind = Kind::new(HIGH).await;
            let world = World::new(&kind);
            let journal = world.journal();
            fail(&kind, 0, 3);
            *(if of_rows { &world.store.rows } else { &world.store.state }).lock().unwrap() = next;
            look(&kind, &journal, &[row(1, "a", 90.0)], 1).await;
            fail(&kind, 0, 0);
            for second in 2..12 {
                look(&kind, &journal, &[], second).await;
            }
            let found = (world.log.sorted().len(), left(&journal).await, world.files().await);
            if found.0 != 1 || found.1 != 0 {
                wrong.push(format!("{next:?} rows {of_rows}: events, left, files: {found:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The first process has stored its state, and is slow to look whether it is the newest one. Meanwhile, the second one
/// goes on from there.
#[tokio::test]
async fn a_failed_commit_survives_a_faster_process() {
    let kind = Kind::new(HIGH).await;
    let other = Kind::new(HIGH).await;
    let world = World::new(&kind);
    let (one, two) = (world.journal(), world.journal());
    fail(&kind, 0, 3);
    fail(&other, 0, 1);
    *world.store.state.lock().unwrap() = Next::Held;
    let both = async {
        world.store.held.notified().await;
        look(&other, &two, &[row(2, "b", 20.0)], 2).await;
        world.store.go_on.notify_one();
    };
    let rows = [row(1, "a", 90.0)];
    futures::join!(look(&kind, &one, &rows, 1), both);
    fail(&kind, 0, 0);
    fail(&other, 0, 0);
    for second in 3..12 {
        look(&kind, &one, &[], second).await;
    }
    assert_eq!((world.log.sorted().len(), left(&one).await), (1, 0));
}

/// A process ends between the file with the rows and the state, or between the state and what follows.
#[tokio::test]
async fn files_of_a_process_that_ended_are_removed() {
    let mut found = vec![];
    for of_rows in [true, false] {
        let mut kind = Kind::new(HIGH).await;
        let world = World::new(&kind);
        fail(&kind, 0, 3);
        *(if of_rows { &world.store.rows } else { &world.store.state }).lock().unwrap() = Next::Held;
        let rows = [row(1, "a", 90.0)];
        let ended = world.journal();
        tokio::select! {
            () = look(&kind, &ended, &rows, 1) => panic!("it didn't end"),
            () = world.store.held.notified() => {}
        }
        fail(&kind, 0, 0);
        // Another one gets the batch again.
        let journal = world.journal();
        look(&kind, &journal, &rows, 2).await;
        for second in 3..9 {
            look(&kind, &journal, &[row(second, "b", 20.0)], second).await;
        }
        // Nobody knows for a day whether its process goes on and stores a state that refers to it.
        assert_eq!(world.files().await, usize::from(of_rows));
        kind.rules.journal = journal;
        kind.rules.look_around_at(true, Utc::now() + TimeDelta::hours(25)).await.unwrap();
        found.push((of_rows, world.log.sorted().len(), left(&kind.rules.journal).await, world.files().await));
    }
    assert_eq!(found, [(true, 1, 0, 0), (false, 1, 0, 0)], "of rows, events, left, files");
}

/// What a look forgets is counted once it is stored, however often that takes.
#[tokio::test]
async fn a_series_that_is_forgotten_is_counted_once() {
    let kind = Kind::with_limits(HIGH, "{max_rule_series: 2}").await;
    let world = World::new(&kind);
    let journal = world.journal();
    look(&kind, &journal, &[row(1, "a", 20.0), row(2, "b", 20.0)], 2).await;
    for next in [Next::Fails, Next::Fine] {
        *world.store.state.lock().unwrap() = next;
        let looked = kind.rules.look(&journal, WHOLE, &kind.batch(&[row(3, "c", 20.0)]), &[], START + 3 * SECOND).await;
        assert_eq!(looked.is_err(), next == Next::Fails);
        let forgotten = kind.rules.counters.snapshot().rule_series_forgotten;
        assert_eq!(forgotten, u64::from(next == Next::Fine));
    }
}

/// An events table that takes long for the first events, until the test says so.
#[derive(Debug, Default)]
struct Slow {
    log: All,
    waits: std::sync::atomic::AtomicBool,
    held: tokio::sync::Notify,
    go_on: tokio::sync::Notify,
    appends: AtomicUsize,
}

#[async_trait]
impl EventLog for Slow {
    async fn append(&self, id: &str, rows: &[RecordBatch]) -> Result<bool, AppendError> {
        self.appends.fetch_add(1, Ordering::SeqCst);
        if self.waits.swap(false, Ordering::SeqCst) {
            self.held.notify_one();
            self.go_on.notified().await;
        }
        self.log.append(id, rows).await
    }
}

/// The clock's look has read the state, and writes the events of before. Meanwhile, rows come with which a wait begins.
/// They wait for that look, and don't write the same events once more.
#[tokio::test]
async fn a_look_that_takes_long_forgets_no_deadline() {
    let mut kind = Kind::new(&format!("{HIGH}, {{name: r, {ANSWER}}}")).await;
    let world = World::new(&kind);
    let slow = Arc::new(Slow::default());
    kind.rules.journal =
        Journal::new(world.store.clone(), Path::from("rules"), world.id.clone(), slow.clone(), Arc::default());
    let (rules, now) = (&kind.rules, START + 2 * SECOND);
    let one = kind.batch(&[Row { kind: "other", ..row(1, "a", 90.0) }]);
    assert!(rules.watch(WHOLE, &one, &[]).await.unwrap());
    slow.waits.store(true, Ordering::SeqCst);
    let two = kind.batch(&[row(2, "a", 90.0)]);
    let rows = async {
        slow.held.notified().await;
        let mut look = std::pin::pin!(rules.look(&rules.journal, WHOLE, &two, &[], now));
        assert!(tokio::time::timeout(Duration::from_millis(50), &mut look).await.is_err());
        slow.go_on.notify_one();
        look.await.unwrap();
    };
    let (clock, ()) = futures::join!(rules.look(&rules.journal, WHOLE, &[], &[], now), rows);
    clock.unwrap();
    assert!(!slow.waits.load(Ordering::SeqCst));
    assert_eq!(slow.appends.load(Ordering::SeqCst), 1);
    assert!(lock(&rules.due).contains_key(WHOLE));
}

const ANSWER: &str = "expected: {start: kind = 'cmd', expect: kind = 'ok', within: 15s}";

/// The pipeline was stopped, and the answer waits in the source. Somebody runs `timelake-ingest rules retry`.
#[tokio::test]
async fn the_retry_command_gives_rows_time_to_arrive_too() {
    let mut kind = Kind::new(&format!("{{name: r, settle: 20s, {ANSWER}}}")).await;
    let world = World::new(&kind);
    look(&kind, &world.journal(), &[Row { kind: "cmd", ..row(1, "a", 0.0) }], 1).await;
    kind.rules.journal = world.journal();
    assert_eq!(kind.rules.retry_all(Otherwise::Keep).await.unwrap(), 0);
    kind.rules.publish_left().await.unwrap();
    kind.commit("late", &[Row { kind: "ok", ..row(5, "a", 0.0) }]).await;
    assert_eq!(world.log.sorted(), [""; 0]);
}

/// The answer was in a commit that the rule never looks at, or too late.
#[tokio::test]
async fn the_clock_after_a_record_is_gone() {
    let mut wrong = vec![];
    for per in ["", "per: [site], "] {
        for otherwise in [Otherwise::Keep, Otherwise::Forget] {
            let kind = Kind::new(&format!("{{name: r, {per}settle: 20s, {ANSWER}}}")).await;
            let world = World::new(&kind);
            let journal = world.journal();
            look(&kind, &journal, &[Row { kind: "cmd", ..row(1, "a", 0.0) }], 1).await;
            fail(&kind, 0, u32::MAX);
            look(&kind, &journal, &[Row { kind: "ok", ..row(5, "a", 0.0) }], 5).await;
            for _ in 0..5 {
                look(&kind, &journal, &[], 6).await;
            }
            fail(&kind, 0, 0);
            // The rule goes on with another series of the site.
            look(&kind, &journal, &[Row { kind: "other", ..row(7, "b", 0.0) }], 7).await;
            fail(&kind, 0, u32::from(otherwise == Otherwise::Forget));
            let retry =
                Look { rows: &[], batches: &[], now: START + 8 * SECOND, from: i64::MIN, retry: Some(otherwise) };
            kind.rules.look_from(&journal, WHOLE, retry).await.unwrap();
            assert_eq!(left(&journal).await, 0);
            look(&kind, &journal, &[], 10_000).await;
            if !world.log.sorted().is_empty() {
                wrong.push(format!("{per:?} {otherwise:?}: {:?}", world.log.sorted()));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

const KINDS: [&str; 14] = [
    HIGH,
    "{name: per, per: [site], range: {column: value, max: 80, count: 2, for: 3s}}",
    "{name: held, range: {column: value, max: 80, for: 6s}}",
    "{name: jump, rate_of_change: {column: value, max: 20, per: 1s}}",
    "{name: jumps, per: [site], rate_of_change: {column: value, max: 20, per: 1s}}",
    "{name: flat, per: [site], flatline: {column: value, for: 10s}}",
    "{name: sql, sql: {when: value > 80, count: 2, column: value}}",
    "{name: often, settle: 9000h, too_often: {when: kind = 'cmd', count: 3, within: 20s}}",
    "{name: count, settle: 9000h, late_rows: count, too_often: {count: 3, within: 20s}}",
    "{name: counts, settle: 9000h, per: [site], late_rows: count, too_often: {count: 4, within: 9s}}",
    "{name: answer, settle: 9000h, expected: {start: kind = 'cmd', expect: kind = 'ok', abort: kind = 'stop', within: 15s}}",
    "{name: answers, settle: 9000h, per: [site], late_rows: count, expected: {start: kind = 'cmd', expect: kind = 'ok', within: 15s}}",
    "{name: rare, settle: 9000h, min_interval: 60s, range: {column: value, max: 80}}",
    "{name: rares, settle: 9000h, per: [site], min_interval: 45s, too_often: {count: 2, within: 6s}}",
];

fn some_rows(rng: &mut StdRng) -> Vec<Row> {
    let devices = [("x", "a"), ("x", "b"), ("x", "c"), ("y", "a")];
    let mut rows = super::kinds::rows(rng, &devices);
    for row in &mut rows {
        row.arrives = row.time + rng.random_range(0..9);
    }
    rows.sort_by_key(|row| row.arrives);
    rows
}

const YEARS: i64 = 31_536_000 * 2;

/// The rules look at each row by itself, and nothing fails.
async fn truth(kind: &Kind, rows: &[Row]) -> Vec<String> {
    let world = World::new(kind);
    let journal = world.journal();
    for row in rows {
        look(kind, &journal, std::slice::from_ref(row), row.arrives).await;
    }
    for years in 1..20 {
        look(kind, &journal, &[], years * YEARS).await;
    }
    world.log.sorted()
}

fn differences(found: &[String], expected: &[String]) -> Option<String> {
    let more: Vec<_> = found.iter().filter(|event| !expected.contains(event)).collect();
    let less: Vec<_> = expected.iter().filter(|event| !found.contains(event)).collect();
    (found != expected).then(|| format!("+ {} {:?}\n- {} {:?}", more.len(), more.first(), less.len(), less.first()))
}

/// Two processes, rules that fail for some looks, a store that doesn't always answer, processes that end, and batches
/// that come again: all events are the same with all their columns, also their ids.
async fn passes(seeds: std::ops::Range<u64>) {
    let kinds = [Kind::new(&KINDS.join(", ")).await, Kind::new(&KINDS.join(", ")).await];
    let (mut wrong, mut events, mut failures) = (vec![], 0, 0);
    for seed in seeds {
        let mut rng = StdRng::seed_from_u64(seed);
        let rows = some_rows(&mut rng);
        let expected = truth(&kinds[0], &rows).await;
        let world = World::new(&kinds[0]);
        let mut journals = [world.journal(), world.journal()];
        let (mut done, mut now) = (0, 0);
        while done < rows.len() {
            let end = (done + rng.random_range(1..8)).min(rows.len());
            let from = if rng.random_bool(0.3) { rng.random_range(0..=done) } else { done };
            let at = usize::from(rng.random_bool(0.3));
            let passed =
                |kind: &Kind| kind.rules.in_force().readings.iter().all(|r| r.failures.load(Ordering::SeqCst) == 0);
            if left(&journals[at]).await == 0 && kinds.iter().all(passed) && rng.random_bool(0.4) {
                for rule in 0..KINDS.len() {
                    if rng.random_bool(0.3) {
                        fail(&kinds[at], rule, rng.random_range(3..8));
                        failures += 1;
                    }
                }
            }
            if rng.random_bool(0.2) {
                let next = [Next::Fails, Next::Lost][rng.random_range(0..2)];
                *(if rng.random_bool(0.5) { &world.store.rows } else { &world.store.state }).lock().unwrap() = next;
            }
            now = now.max(rows[end - 1].arrives);
            if rng.random_bool(0.3) {
                look(&kinds[at], &journals[at], &[], now).await;
            }
            look(&kinds[at], &journals[at], &rows[from..end], now).await;
            if rng.random_bool(0.2) {
                journals[at] = world.journal();
            }
            done = end;
        }
        for kind in &kinds {
            (0..KINDS.len()).for_each(|rule| fail(kind, rule, 0));
        }
        for years in 1..20 {
            look(&kinds[0], &journals[0], &[], years * YEARS).await;
        }
        events += expected.len();
        let (left, files) = (left(&journals[0]).await, world.files().await);
        let differ = differences(&world.log.sorted(), &expected);
        if left > 0 || differ.is_some() {
            wrong.push(format!("seed {seed}, left {left}, files {files}: {}", differ.unwrap_or_default()));
        }
    }
    println!("{events} events, {failures} failures");
    assert!(wrong.is_empty(), "{} wrong:\n{}", wrong.len(), wrong[..wrong.len().min(6)].join("\n"));
}

#[tokio::test]
async fn failures_that_pass_change_nothing_a() {
    Box::pin(passes(0..60)).await;
}

#[tokio::test]
async fn failures_that_pass_change_nothing_b() {
    Box::pin(passes(1_000..1_060)).await;
}

#[tokio::test]
async fn failures_that_pass_change_nothing_c() {
    Box::pin(passes(2_000..2_060)).await;
}

/// A rule never gets over one commit. The later ones are looked at once each: the events are those without that commit.
/// Rules that count rows once find all when they look at it in the end.
#[tokio::test]
async fn later_commits_are_looked_at_once() {
    let mut wrong = vec![];
    for (rule, counts_all) in [(KINDS[0], false), (KINDS[8], true), (KINDS[9], true), (KINDS[7], false)] {
        let kind = Kind::new(rule).await;
        for seed in 0..60 {
            let mut rng = StdRng::seed_from_u64(seed);
            let rows = some_rows(&mut rng);
            let (first, len) = (rng.random_range(0..rows.len() - 4), rng.random_range(1..4));
            let poison = first..first + len;
            // Of the failed commit, no row may be one that others are late to: it isn't there for the comparison.
            let without: Vec<Row> = rows[..first].iter().chain(&rows[poison.end..]).copied().collect();
            let expected = truth(&kind, &without).await;
            let all = truth(&kind, &rows).await;
            let world = World::new(&kind);
            let journal = world.journal();
            for row in &rows[..first] {
                look(&kind, &journal, std::slice::from_ref(row), row.arrives).await;
            }
            fail(&kind, 0, 3);
            look(&kind, &journal, &rows[poison.clone()], rows[poison.end - 1].arrives).await;
            if left(&journal).await == 0 {
                fail(&kind, 0, 0);
                continue;
            }
            for (n, row) in rows[poison.end..].iter().enumerate() {
                fail(&kind, 0, u32::from(n < 5));
                look(&kind, &journal, std::slice::from_ref(row), row.arrives).await;
            }
            for _ in 0..5_usize.saturating_sub(rows.len() - poison.end) {
                fail(&kind, 0, 1);
                look(&kind, &journal, &[], rows[rows.len() - 1].arrives).await;
            }
            fail(&kind, 0, 0);
            let still = left(&journal).await;
            let found = world.log.sorted();
            // The clock has done nothing yet, so only what is raised by rows can be compared.
            let of_rows = |events: &[String]| -> Vec<String> {
                events.iter().filter(|event| event.contains(r#""reason":"rows""#)).cloned().collect()
            };
            let late = rows[poison.end..].iter().any(|row| {
                rows[poison.clone()].iter().any(|p| (p.site, p.device) == (row.site, row.device) && p.time >= row.time)
            });
            if still != 1 {
                wrong.push(format!("{rule} seed {seed}: {still} left"));
            } else if !late && let Some(differ) = differences(&of_rows(&found), &of_rows(&expected)) {
                wrong.push(format!("{rule} seed {seed}, before the retry: {differ}"));
            }
            let retry = Look {
                rows: &[],
                batches: &[],
                now: START + rows[rows.len() - 1].arrives * SECOND,
                from: i64::MIN,
                retry: Some(Otherwise::Keep),
            };
            kind.rules.look_from(&journal, WHOLE, retry).await.unwrap();
            if counts_all {
                // How many rows the incidents have in the end doesn't depend on the order.
                let known = journal.read(WHOLE).await.unwrap();
                let hashes: usize = known
                    .state
                    .series
                    .values()
                    .chain(known.state.groups.values())
                    .flat_map(|series| series.rules.values())
                    .filter_map(|memory| memory.waits.as_ref())
                    .map(|waits| waits.hashes.len())
                    .sum();
                journal.keep(WHOLE, known);
                let mut rows: Vec<_> = rows.iter().map(|r| format!("{r:?}")).collect();
                rows.sort();
                rows.dedup();
                if hashes != rows.len() {
                    wrong.push(format!("{rule} seed {seed}: {hashes} of {} rows, {} events", rows.len(), all.len()));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} wrong:\n{}", wrong.len(), wrong[..wrong.len().min(8)].join("\n"));
}

/// Two processes with the same batches at the same time, and one of them fails now and then.
async fn both(seeds: std::ops::Range<u64>, again: bool) {
    let kinds = [Kind::new(&KINDS.join(", ")).await, Kind::new(&KINDS.join(", ")).await];
    let mut wrong = vec![];
    for seed in seeds {
        let mut rng = StdRng::seed_from_u64(seed);
        let rows = some_rows(&mut rng);
        let expected = truth(&kinds[0], &rows).await;
        let world = World::new(&kinds[0]);
        *world.store.pauses.lock().unwrap() = Some(StdRng::seed_from_u64(seed + 1));
        let mut cuts = vec![];
        let mut done = 0;
        while done < rows.len() {
            let end = (done + rng.random_range(1..8)).min(rows.len());
            cuts.push((done..end, rng.random_bool(0.3)));
            done = end;
        }
        let process = async |at: usize| {
            let journal = world.journal();
            for (rows_of, fails) in &cuts {
                if at == 0 && *fails {
                    for rule in (0..KINDS.len()).filter(|rule| (rule + rows_of.start) % 3 == 0) {
                        fail(&kinds[0], rule, 3);
                    }
                }
                let now = rows[..rows_of.end].iter().map(|row| row.arrives).max().unwrap();
                if again && at == 0 && rows_of.start % 2 == 0 {
                    *world.store.state.lock().unwrap() = Next::Again;
                }
                look(&kinds[at], &journal, &rows[rows_of.clone()], now).await;
            }
        };
        futures::join!(process(0), process(1));
        (0..KINDS.len()).for_each(|rule| fail(&kinds[0], rule, 0));
        *world.store.pauses.lock().unwrap() = None;
        let journal = world.journal();
        for years in 1..20 {
            look(&kinds[0], &journal, &[], years * YEARS).await;
        }
        let left = left(&journal).await;
        let differ = differences(&world.log.sorted(), &expected);
        if left > 0 || differ.is_some() || !again && world.files().await > 0 {
            wrong.push(format!(
                "seed {seed}, left {left}, files {}: {}",
                world.files().await,
                differ.unwrap_or_default()
            ));
        }
    }
    assert!(wrong.is_empty(), "{} wrong:\n{}", wrong.len(), wrong[..wrong.len().min(6)].join("\n"));
}

#[tokio::test]
async fn two_processes_at_once_change_nothing_a() {
    Box::pin(both(0..60, false)).await;
}

#[tokio::test]
async fn two_processes_at_once_change_nothing_b() {
    Box::pin(both(500..560, false)).await;
}

/// Whatever is forgotten, late, or looked at again: no two events have one id, and those of an incident belong together.
#[tokio::test]
async fn ids_are_unique_and_pairs_match() {
    let mut wrong = vec![];
    for limits in ["{}", "{max_rule_series: 2, max_occurrences: 5}", "{max_occurrences: 3}"] {
        let rules = KINDS.join(", ").replace("9000h", "20s").replace("count: 4", "count: 3");
        let kind = Kind::with_limits(&rules, limits).await;
        for seed in 0..80 {
            let mut rng = StdRng::seed_from_u64(seed);
            let rows = some_rows(&mut rng);
            let world = World::new(&kind);
            let mut journal = world.journal();
            let (mut done, mut now) = (0, 0);
            while done < rows.len() {
                let end = (done + rng.random_range(1..8)).min(rows.len());
                if rng.random_bool(0.3) {
                    fail(&kind, rng.random_range(0..KINDS.len()), rng.random_range(0..20));
                }
                now = now.max(rows[end - 1].arrives);
                look(&kind, &journal, &rows[done..end], now).await;
                if rng.random_bool(0.2) {
                    journal = world.journal();
                    let otherwise = if rng.random_bool(0.3) { Otherwise::Forget } else { Otherwise::Keep };
                    let retry = Look {
                        rows: &[],
                        batches: &[],
                        now: START + now * SECOND,
                        from: i64::MIN,
                        retry: Some(otherwise),
                    };
                    kind.rules.look_from(&journal, WHOLE, retry).await.unwrap();
                }
                done = end;
            }
            (0..KINDS.len()).for_each(|rule| fail(&kind, rule, 0));
            for years in 1..20 {
                look(&kind, &journal, &[], years * YEARS).await;
            }
            let events: Vec<serde_json::Value> =
                world.log.sorted().iter().map(|event| serde_json::from_str(event).unwrap()).collect();
            let ids: HashSet<&str> = events.iter().map(|event| event["id"].as_str().unwrap()).collect();
            if ids.len() != events.len() {
                wrong.push(format!("{limits} seed {seed}: {} ids for {} events", ids.len(), events.len()));
            }
            let mut incidents = BTreeMap::<&str, Vec<&serde_json::Value>>::new();
            for event in &events {
                incidents.entry(event["incident"].as_str().unwrap()).or_default().push(event);
            }
            for (id, of) in incidents {
                let states: Vec<&str> = of.iter().map(|event| event["state"].as_str().unwrap()).collect();
                let raised = states.iter().filter(|state| **state == "raised").count();
                if raised != 1 || states.len() > 2 {
                    wrong.push(format!("{limits} seed {seed}: {id} {states:?} {}", of[0]));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{} wrong:\n{}", wrong.len(), wrong[..wrong.len().min(8)].join("\n"));
}

/// The answer is in a commit for which there was no place any more. What waits is over then, also if somebody gives the
/// commits up before its time has come. A later wait has nothing to do with it.
#[tokio::test]
async fn the_clock_knows_of_commits_beyond_the_limit() {
    for (per, late_rows) in [("", "ignore"), ("", "count"), ("per: [site], ", "ignore")] {
        for gives_up in [false, true] {
            let about = format!("{per}{late_rows} {gives_up}");
            let rule = format!("{{name: r, {per}late_rows: {late_rows}, settle: 20s, {ANSWER}}}");
            let kind = Kind::new(&rule).await;
            let world = World::new(&kind);
            let journal = world.journal();
            look(&kind, &journal, &[Row { kind: "cmd", ..row(1, "a", 0.0) }], 1).await;
            fail(&kind, 0, u32::MAX);
            for n in 0..100 {
                look(&kind, &journal, &[Row { kind: "other", site: "y", ..row(n - 200, "b", 0.0) }], 2).await;
            }
            look(&kind, &journal, &[Row { kind: "ok", ..row(5, "a", 0.0) }], 5).await;
            assert_eq!(left(&journal).await, 101, "{about}");
            if gives_up {
                let now = START + 6 * SECOND;
                let forget = Look { rows: &[], batches: &[], now, from: i64::MIN, retry: Some(Otherwise::Forget) };
                kind.rules.look_from(&journal, WHOLE, forget).await.unwrap();
                assert_eq!(left(&journal).await, 0, "{about}");
            }
            fail(&kind, 0, 0);
            look(&kind, &journal, &[], 10_000).await;
            assert_eq!(world.log.sorted(), [""; 0], "{about}");
            look(&kind, &journal, &[Row { kind: "cmd", ..row(10_001, "a", 0.0) }], 10_001).await;
            look(&kind, &journal, &[], 20_000).await;
            assert_eq!(world.log.sorted().len(), 1, "{about}");
        }
    }
}

/// While rows wait, the rule becomes another one of the same name, or goes away, or the table is another one.
#[tokio::test]
async fn rules_and_tables_that_change_while_rows_wait() {
    let mut found = vec![];
    for (what, rule) in [
        ("same", HIGH),
        ("expected", "{name: high, expected: {start: kind = 'cmd', expect: kind = 'ok', within: 15s}}"),
        ("group", "{name: high, per: [site], range: {column: value, max: 80}}"),
        // The row that waits is the eighth.
        ("counts", "{name: high, per: [site], late_rows: count, too_often: {count: 8, within: 1m}}"),
        ("gone", "{name: other, range: {column: value, max: 80}}"),
    ] {
        let old = Kind::new(HIGH).await;
        let world = World::new(&old);
        let journal = world.journal();
        fail(&old, 0, u32::MAX);
        look(&old, &journal, &[row(1, "a", 90.0)], 1).await;
        let new = Kind::new(rule).await;
        let journal = world.journal();
        for second in 2..9 {
            look(&new, &journal, &[row(second, "b", 20.0)], second).await;
        }
        found.push((what, world.log.sorted().len(), left(&journal).await, world.files().await));
    }
    let old = Kind::new(HIGH).await;
    let mut world = World::new(&old);
    fail(&old, 0, u32::MAX);
    look(&old, &world.journal(), &[row(1, "a", 90.0)], 1).await;
    world.id = "another".into();
    fail(&old, 0, 0);
    let journal = world.journal();
    look(&old, &journal, &[row(2, "b", 20.0)], 2).await;
    found.push(("table", world.log.sorted().len(), left(&journal).await, world.files().await));
    println!("{found:?}");
    let expected = [
        ("same", 1, 0, 0),
        ("expected", 0, 0, 0),
        ("group", 2, 0, 0),
        ("counts", 1, 0, 0),
        ("gone", 0, 0, 0),
        // Here both have one folder. Otherwise it has the id of the table, and the file goes with the old one.
        ("table", 0, 0, 1),
    ];
    assert_eq!(found, expected, "what, events, left, files");
}

/// An answer that came in the time it had. The clock of the process that looked at the command was two hours ahead, and
/// its successor's is right.
#[tokio::test]
async fn a_clock_that_was_ahead_leaves_time_to_arrive() {
    let kind = Kind::new(&format!("{{name: r, settle: 60s, {ANSWER}}}")).await;
    let world = World::new(&kind);
    let journal = world.journal();
    // The rows come 100 seconds after their time.
    look(&kind, &journal, &[Row { kind: "cmd", ..row(1, "a", 0.0) }], 7_301).await;
    look(&kind, &journal, &[], 102).await;
    look(&kind, &journal, &[Row { kind: "ok", ..row(5, "a", 0.0) }], 105).await;
    assert_eq!(world.log.sorted(), [""; 0]);
}

#[tokio::test]
async fn two_processes_and_a_store_that_asks_twice_change_nothing() {
    Box::pin(both(0..60, true)).await;
}

/// 101 commits of another site that the rule failed on, and looked at again, but for the one there was no place for.
async fn lose_one(kind: &Kind, rule: usize, journal: &Journal) {
    fail(kind, rule, u32::MAX);
    for n in 0..101 {
        look(kind, journal, &[Row { kind: "other", site: "y", ..row(n - 200, "b", 0.0) }], 2).await;
    }
    fail(kind, rule, 0);
    let retry = Look { rows: &[], batches: &[], now: START + 3 * SECOND, from: i64::MIN, retry: Some(Otherwise::Keep) };
    kind.rules.look_from(journal, WHOLE, retry).await.unwrap();
    assert_eq!(left(journal).await, 1);
}

/// Long after a commit was lost, a failure that passes with the next look still changes nothing.
#[tokio::test]
async fn a_failure_that_passes_long_after_a_loss_changes_nothing() {
    let mut found = vec![];
    for loses in [false, true] {
        for (what, rule) in [
            ("answer", format!("{{name: r, settle: 20s, {ANSWER}}}")),
            ("run", "{name: r, range: {column: value, max: 80, count: 2}}".into()),
        ] {
            let kind = Kind::new(&rule).await;
            let world = World::new(&kind);
            let journal = world.journal();
            if loses {
                lose_one(&kind, 0, &journal).await;
            }
            look(&kind, &journal, &[Row { kind: "cmd", ..row(100_000, "a", 90.0) }], 100_000).await;
            fail(&kind, 0, 3);
            look(&kind, &journal, &[Row { kind: "other", ..row(100_001, "a", 90.0) }], 100_001).await;
            look(&kind, &journal, &[], 100_002).await;
            look(&kind, &journal, &[], 200_000).await;
            found.push((loses, what, world.log.sorted().len()));
        }
    }
    assert_eq!(found, [(false, "answer", 1), (false, "run", 1), (true, "answer", 1), (true, "run", 1)]);
}

/// Neither of two lost commits has a row of the time in which the answer was due, but their span has.
#[tokio::test]
async fn two_losses_far_apart_hide_nothing_between_them() {
    let mut found = vec![];
    for second_loss in [false, true] {
        let kind = Kind::new(&format!("{{name: r, settle: 20s, {ANSWER}}}")).await;
        let world = World::new(&kind);
        let journal = world.journal();
        fail(&kind, 0, u32::MAX);
        for n in 0..101 {
            look(&kind, &journal, &[Row { kind: "other", site: "y", ..row(n - 200, "b", 0.0) }], 2).await;
        }
        fail(&kind, 0, 0);
        look(&kind, &journal, &[Row { kind: "cmd", ..row(1_000, "a", 0.0) }], 1_000).await;
        if second_loss {
            fail(&kind, 0, 3);
            look(&kind, &journal, &[Row { kind: "other", site: "y", ..row(1_020, "b", 0.0) }], 1_020).await;
            fail(&kind, 0, 0);
        }
        for second in [1_034, 1_035, 1_100] {
            look(&kind, &journal, &[], second).await;
        }
        found.push((second_loss, world.log.sorted().len()));
    }
    assert_eq!(found, [(false, 1), (true, 1)]);
}

/// A rule that has lost a commit goes on after the newest row of a series that it can have had, in the order of the
/// times, and with a group as with a series.
#[tokio::test]
async fn a_loss_ends_only_the_runs_that_it_can_have_been_in() {
    let mut found = vec![];
    for per in ["", ", per: [site]"] {
        // The commit that was lost has rows up to -100. Whoever has seen a later one can't have missed any.
        for first in [-150, -99, 100] {
            let kind = Kind::new(&format!("{{name: r, range: {{column: value, max: 80, count: 2}}{per}}}")).await;
            let world = World::new(&kind);
            let journal = world.journal();
            look(&kind, &journal, &[Row { kind: "other", ..row(first, "a", 90.0) }], 101).await;
            lose_one(&kind, 0, &journal).await;
            fail(&kind, 0, 3);
            look(&kind, &journal, &[Row { kind: "other", ..row(200, "a", 90.0) }], 200).await;
            look(&kind, &journal, &[], 201).await;
            found.push(world.log.sorted().len());
        }
    }
    assert_eq!(found, [0, 1, 1, 0, 1, 1]);
}

/// How far a rule has come in a group is its own: another rule that has looked at the newer rows says nothing about it.
#[tokio::test]
async fn another_rule_does_not_show_that_a_group_has_no_lost_rows() {
    // The first one has an incident with the first row, and remembers the time of each later one.
    let rules = "{name: other, per: [site], range: {column: value, max: 10}},
        {name: r, per: [site], range: {column: value, max: 80, count: 2}}";
    let kind = Kind::new(rules).await;
    let mut found = vec![];
    for first in [-150, -99] {
        let world = World::new(&kind);
        let journal = world.journal();
        look(&kind, &journal, &[row(first, "a", 90.0)], 101).await;
        lose_one(&kind, 1, &journal).await;
        fail(&kind, 1, 3);
        look(&kind, &journal, &[row(200, "a", 90.0)], 200).await;
        look(&kind, &journal, &[], 201).await;
        found.push(world.log.sorted().len());
    }
    assert_eq!(found, [1, 2]);
}
