//! The conformance kit for [`LedgerSource`]
//! (docs/cardo-subscriptions-v1.md §2.3): any implementation runs [`run`]
//! against itself in a test. cardo runs it over the reference ledger.
//!
//! `make` builds a fresh, empty source and a [`Mutator`] that writes to it.
//! The kit drives a scripted history with interior holes, deletes at the
//! head, compaction, pruning and a replaced incarnation, plus a leg that
//! reads while another thread appends, and asserts invariants 1–7 as it
//! goes. A violated invariant panics with `S1 invariant <n> (<name>)`, where
//! S1 is the spec's label for this interface; a failed mutation or read
//! panics with `S1 kit setup`, which is never an invariant's verdict.

use super::{LedgerRow, LedgerSource, ReadBatch};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

/// What a [`Mutator`] call fails with. The kit reports it as a setup failure.
pub type KitError = Box<dyn std::error::Error + Send + Sync>;

/// Writes to the source under test. Each call commits before it returns.
pub trait Mutator: Send {
    /// Appends one row and returns its seq.
    fn append(
        &mut self,
        kind: &str,
        identity: &Map<String, Value>,
        payload: &Value,
    ) -> Result<i64, KitError>;
    /// Allocates at least one seq that never becomes a row of this source,
    /// so its seqs have a hole. The reference ledger's hole is an append to
    /// another ledger in the same database.
    fn hole(&mut self) -> Result<(), KitError>;
    /// Deletes one row.
    fn delete(&mut self, seq: i64) -> Result<(), KitError>;
    /// Replaces one row's payload.
    fn compact(&mut self, seq: i64, payload: &Value) -> Result<(), KitError>;
    /// Prunes rows at or below `seq`, moving the floor.
    fn prune_through(&mut self, seq: i64) -> Result<(), KitError>;
    /// Replaces the ledger: a new incarnation with no rows.
    fn replace(&mut self) -> Result<(), KitError>;
    /// The source's filter for rows of these kinds, or for every row.
    fn filter(&self, kinds: Option<&[&str]>) -> Value;
}

/// Runs the kit. Panics on the first violation.
pub fn run<S, M>(mut make: impl FnMut() -> (S, M))
where
    S: LedgerSource,
    M: Mutator,
{
    let (source, mutator) = make();
    History::new(&source, mutator).run();
    let (source, mutator) = make();
    concurrent(&source, mutator);
}

const KINDS: [&str; 3] = ["a", "b", "c"];
const LIMITS: [usize; 5] = [1, 2, 3, 5, 1000];

fn filters() -> Vec<Option<Vec<&'static str>>> {
    vec![
        None,
        Some(vec!["a"]),
        Some(vec!["b", "c"]),
        Some(vec!["absent"]),
    ]
}

fn violated(invariant: u32, name: &str, detail: String) -> ! {
    panic!("S1 invariant {invariant} ({name}): {detail}");
}

fn check(holds: bool, invariant: u32, name: &str, detail: impl FnOnce() -> String) {
    if !holds {
        violated(invariant, name, detail());
    }
}

fn setup<T>(what: &str, outcome: Result<T, impl std::fmt::Display>) -> T {
    outcome.unwrap_or_else(|error| panic!("S1 kit setup: {what}: {error}"))
}

/// A deterministic generator, so a failure replays exactly.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }
}

#[derive(Debug, Clone)]
struct Expected {
    kind: String,
    identity: Map<String, Value>,
    payload: Value,
    /// At or below a floor the source reported, so it may be gone.
    maybe_gone: bool,
}

fn matches(kinds: &Option<Vec<&str>>, kind: &str) -> bool {
    kinds.as_ref().is_none_or(|kinds| kinds.contains(&kind))
}

fn identity_for(n: usize, kind: &str) -> Map<String, Value> {
    let Value::Object(identity) = json!({"n": n, "kind": kind}) else {
        unreachable!()
    };
    identity
}

/// What the kit expects of the source at one incarnation.
struct Model {
    incarnation: String,
    rows: BTreeMap<i64, Expected>,
    floor: i64,
    head: i64,
    /// The highest seq this incarnation ever returned from an append.
    appended: i64,
}

impl Model {
    /// Checks one batch read at `after` against the rows the model holds.
    /// `head_after` is the source's head read after the batch.
    fn check_batch(
        &self,
        after: i64,
        kinds: &Option<Vec<&str>>,
        limit: usize,
        batch: &ReadBatch,
        head_after: i64,
    ) {
        let at = || format!("read_after({after}, {kinds:?}, {limit})");
        check(
            batch.incarnation == self.incarnation,
            7,
            "incarnation",
            || {
                format!(
                    "{} answered incarnation {}, expected {}",
                    at(),
                    batch.incarnation,
                    self.incarnation
                )
            },
        );
        check(batch.floor >= self.floor, 4, "floor", || {
            format!(
                "{} answered floor {} below the floor {} already reported",
                at(),
                batch.floor,
                self.floor
            )
        });
        check(batch.rows.len() <= limit, 3, "coverage", || {
            format!("{} returned {} rows", at(), batch.rows.len())
        });
        let mut previous = after;
        for row in &batch.rows {
            check(row.seq > previous, 1, "seq", || {
                format!(
                    "{} returned seq {} after {previous}: rows must ascend above after",
                    at(),
                    row.seq
                )
            });
            previous = row.seq;
            check(matches(kinds, &row.kind), 8, "filter", || {
                format!("{} returned row {} of kind {}", at(), row.seq, row.kind)
            });
            self.check_row(row, &at);
        }
        check(batch.scanned_through <= head_after, 3, "coverage", || {
            format!(
                "{} scanned through {} past the head {head_after}",
                at(),
                batch.scanned_through
            )
        });
        if let Some(last) = batch.rows.last() {
            check(batch.scanned_through >= last.seq, 3, "coverage", || {
                format!(
                    "{} scanned through {} below its last row {}",
                    at(),
                    batch.scanned_through,
                    last.seq
                )
            });
        }
        let returned: Vec<i64> = batch.rows.iter().map(|row| row.seq).collect();
        for (seq, expected) in self
            .rows
            .range(after + 1..batch.scanned_through.max(after) + 1)
        {
            if expected.maybe_gone || !matches(kinds, &expected.kind) {
                continue;
            }
            check(returned.contains(seq), 3, "coverage", || {
                format!(
                    "{} scanned through {} but left out matching row {seq} (returned {returned:?})",
                    at(),
                    batch.scanned_through
                )
            });
        }
    }

    fn check_row(&self, row: &LedgerRow, at: &dyn Fn() -> String) {
        let Some(expected) = self.rows.get(&row.seq) else {
            violated(
                3,
                "coverage",
                format!(
                    "{} returned row {}, which this incarnation never committed or has deleted",
                    at(),
                    row.seq
                ),
            );
        };
        check(
            row.kind == expected.kind && row.identity == expected.identity,
            6,
            "payload",
            || {
                format!(
                    "{} returned row {} as {} {:?}; it was appended as {} {:?}",
                    at(),
                    row.seq,
                    row.kind,
                    row.identity,
                    expected.kind,
                    expected.identity
                )
            },
        );
        check(row.payload == expected.payload, 6, "payload", || {
            format!(
                "{} returned row {} with payload {}, expected {}",
                at(),
                row.seq,
                row.payload,
                expected.payload
            )
        });
    }

    /// The rows a reader paging from `after` must see, in order.
    fn expected_from(&self, after: i64, kinds: &Option<Vec<&str>>) -> Vec<i64> {
        self.rows
            .range(after + 1..)
            .filter(|(_, row)| !row.maybe_gone && matches(kinds, &row.kind))
            .map(|(seq, _)| *seq)
            .collect()
    }
}

/// Pages from `after` with `limit`, moving by `scanned_through`, until the
/// head. Returns every row seen and every batch with its `after`.
fn page<S: LedgerSource>(
    source: &S,
    after: i64,
    filter: &Value,
    limit: usize,
) -> (Vec<i64>, Vec<(i64, ReadBatch, i64)>) {
    let mut cursor = after;
    let mut seen = Vec::new();
    let mut batches = Vec::new();
    for _ in 0..100_000 {
        let batch = setup("read_after", source.read_after(cursor, filter, limit));
        let head = setup("head", source.head());
        seen.extend(batch.rows.iter().map(|row| row.seq));
        let next = batch.scanned_through;
        batches.push((cursor, batch, head));
        if next >= head {
            return (seen, batches);
        }
        check(next > cursor, 3, "coverage", || {
            format!(
                "paging {filter} by {limit} from {after}: a read at {cursor} below the head {head} scanned through {next}, so the cursor cannot move"
            )
        });
        cursor = next;
    }
    violated(
        3,
        "coverage",
        format!("paging {filter} by {limit} from {after} never reached the head"),
    );
}

struct History<'a, S, M> {
    source: &'a S,
    mutator: M,
    model: Model,
    rng: Rng,
    appends: usize,
}

impl<'a, S: LedgerSource, M: Mutator> History<'a, S, M> {
    fn new(source: &'a S, mutator: M) -> Self {
        let incarnation = setup("incarnation", source.incarnation());
        let head = setup("head", source.head());
        let floor = setup("floor", source.floor());
        Self {
            source,
            mutator,
            model: Model {
                incarnation,
                rows: BTreeMap::new(),
                floor,
                head,
                appended: head,
            },
            rng: Rng(0x5eed_1b1b),
            appends: 0,
        }
    }

    fn run(mut self) {
        check(self.model.floor <= self.model.head, 4, "floor", || {
            format!(
                "a fresh source has floor {} above head {}",
                self.model.floor, self.model.head
            )
        });
        self.check_reads();

        self.append_run(40);
        self.check_reads();

        let seqs: Vec<i64> = self.model.rows.keys().copied().collect();
        for index in [3, 7, 8, 21, 30] {
            self.delete(seqs[index]);
        }
        self.delete_head();
        for index in [1, 9, 22, 35] {
            self.compact(seqs[index]);
        }
        self.check_reads();

        self.prune(seqs[12]);
        self.check_reads();
        self.append_run(15);
        self.delete_head();
        self.append_run(3);
        self.prune(seqs[25]);
        self.check_reads();

        self.replace();
        self.check_reads();
        self.append_run(12);
        self.check_reads();
        let seqs: Vec<i64> = self.model.rows.keys().copied().collect();
        self.delete(seqs[4]);
        self.compact(seqs[5]);
        self.prune(seqs[6]);
        self.check_reads();
    }

    fn append_run(&mut self, count: usize) {
        for _ in 0..count {
            for _ in 0..self.rng.below(3) {
                setup("hole", self.mutator.hole());
                self.check_stable();
            }
            let kind = KINDS[self.rng.below(KINDS.len())];
            self.append(kind);
        }
    }

    fn append(&mut self, kind: &str) {
        self.appends += 1;
        let identity = identity_for(self.appends, kind);
        let payload = json!({"v": self.appends});
        let head_before = setup("head", self.source.head());
        let seq = setup("append", self.mutator.append(kind, &identity, &payload));
        check(
            seq > self.model.appended && seq > head_before,
            1,
            "seq",
            || {
                format!(
                    "append returned seq {seq}; this incarnation already allocated through {} and the head was {head_before}",
                    self.model.appended
                )
            },
        );
        self.model.appended = seq;
        self.model.rows.insert(
            seq,
            Expected {
                kind: kind.to_owned(),
                identity,
                payload,
                maybe_gone: false,
            },
        );
        self.check_stable();
        check(self.model.head >= seq, 5, "head", || {
            format!("head {} is below the appended seq {seq}", self.model.head)
        });
    }

    fn delete(&mut self, seq: i64) {
        setup("delete", self.mutator.delete(seq));
        self.model.rows.remove(&seq);
        self.check_stable();
    }

    /// Deletes the newest row; the head must not move back (invariant 5),
    /// and the next append must not reuse its seq (invariant 1).
    fn delete_head(&mut self) {
        let newest = *self.model.rows.keys().next_back().expect("rows to delete");
        self.delete(newest);
        check(self.model.head >= newest, 5, "head", || {
            format!(
                "deleting the newest row {newest} moved the head back to {}",
                self.model.head
            )
        });
    }

    fn compact(&mut self, seq: i64) {
        let payload = json!({"compacted": seq});
        setup("compact", self.mutator.compact(seq, &payload));
        if let Some(row) = self.model.rows.get_mut(&seq) {
            row.payload = payload;
        }
        self.check_stable();
    }

    fn prune(&mut self, seq: i64) {
        setup("prune_through", self.mutator.prune_through(seq));
        self.check_stable();
        let floor = self.model.floor;
        for (_, row) in self.model.rows.range_mut(..=floor) {
            row.maybe_gone = true;
        }
    }

    fn replace(&mut self) {
        let old = self.model.incarnation.clone();
        setup("replace", self.mutator.replace());
        let incarnation = setup("incarnation", self.source.incarnation());
        check(incarnation != old, 7, "incarnation", || {
            format!("replacing the ledger kept incarnation {old}")
        });
        self.model = Model {
            incarnation,
            rows: BTreeMap::new(),
            floor: setup("floor", self.source.floor()),
            head: setup("head", self.source.head()),
            appended: 0,
        };
        self.check_stable();
    }

    /// After any mutation but a replace: the incarnation stays, and neither
    /// the head nor the floor moves backwards.
    fn check_stable(&mut self) {
        let incarnation = setup("incarnation", self.source.incarnation());
        check(
            incarnation == self.model.incarnation,
            7,
            "incarnation",
            || {
                format!(
                    "the incarnation changed from {} to {incarnation} without a replace",
                    self.model.incarnation
                )
            },
        );
        let head = setup("head", self.source.head());
        check(head >= self.model.head, 5, "head", || {
            format!("the head moved back from {} to {head}", self.model.head)
        });
        let floor = setup("floor", self.source.floor());
        check(floor >= self.model.floor, 4, "floor", || {
            format!("the floor moved back from {} to {floor}", self.model.floor)
        });
        check(floor <= head, 4, "floor", || {
            format!("the floor {floor} is above the head {head}")
        });
        self.model.head = head;
        self.model.floor = floor;
    }

    /// Every read the model can grade: each filter, each limit, from the
    /// floor, from each row and just below it, from each hole and from the
    /// head; then paging through by `scanned_through`.
    fn check_reads(&mut self) {
        let model = &self.model;
        let mut afters = vec![model.floor, model.head];
        for &seq in model.rows.keys() {
            afters.extend([seq, seq - 1, seq + 1]);
        }
        afters.retain(|after| *after >= 0);
        afters.sort_unstable();
        afters.dedup();
        for kinds in filters() {
            let filter = self.mutator.filter(kinds.as_deref());
            for &limit in &LIMITS {
                for &after in &afters {
                    let batch = setup("read_after", self.source.read_after(after, &filter, limit));
                    let head = setup("head", self.source.head());
                    check(batch.floor == model.floor, 2, "one snapshot", || {
                        format!(
                            "read_after({after}) answered floor {} while floor() is {}",
                            batch.floor, model.floor
                        )
                    });
                    model.check_batch(after, &kinds, limit, &batch, head);
                }
                let (seen, _) = page(self.source, model.floor, &filter, limit);
                let expected = model.expected_from(model.floor, &kinds);
                check(seen == expected, 3, "coverage", || {
                    format!(
                        "paging {filter} by {limit} from the floor {} saw {seen:?}, expected {expected:?}",
                        model.floor
                    )
                });
            }
        }
    }
}

/// Reads while another thread appends with holes. Every batch, graded
/// against the final history, must cover its scanned range: a row that
/// commits later can't land at or below a `scanned_through` already
/// answered (invariant 3, no backfill).
fn concurrent<S: LedgerSource, M: Mutator>(source: &S, mut mutator: M) {
    const APPENDS: usize = 300;
    let incarnation = setup("incarnation", source.incarnation());
    let floor = setup("floor", source.floor());
    let probes: Vec<(Option<Vec<&str>>, Value)> = filters()
        .into_iter()
        .map(|kinds| {
            let filter = mutator.filter(kinds.as_deref());
            (kinds, filter)
        })
        .collect();
    let (appended, reads) = std::thread::scope(|scope| {
        let writer = scope.spawn(move || {
            let mut rng = Rng(0xc0c0_a5a5);
            let mut appended = BTreeMap::new();
            for n in 0..APPENDS {
                for _ in 0..rng.below(2) {
                    setup("hole", mutator.hole());
                }
                let kind = KINDS[rng.below(KINDS.len())];
                let identity = identity_for(n, kind);
                let payload = json!({"v": n});
                let seq = setup("append", mutator.append(kind, &identity, &payload));
                appended.insert(
                    seq,
                    Expected {
                        kind: kind.to_owned(),
                        identity,
                        payload,
                        maybe_gone: false,
                    },
                );
            }
            appended
        });
        let mut reads = Vec::new();
        let mut cursors: Vec<i64> = vec![floor; probes.len()];
        let mut seen: Vec<Vec<i64>> = vec![Vec::new(); probes.len()];
        loop {
            let done = writer.is_finished();
            for (index, (_, filter)) in probes.iter().enumerate() {
                loop {
                    let after = cursors[index];
                    let batch = setup("read_after", source.read_after(after, filter, 7));
                    let head = setup("head", source.head());
                    seen[index].extend(batch.rows.iter().map(|row| row.seq));
                    let caught_up = batch.scanned_through >= head || batch.rows.is_empty();
                    cursors[index] = batch.scanned_through.max(after);
                    reads.push((index, after, batch, head));
                    if caught_up {
                        break;
                    }
                }
            }
            if done {
                break;
            }
        }
        let appended = writer.join().expect("concurrent writer panicked");
        (appended, (reads, seen))
    });
    let (reads, seen) = reads;
    let model = Model {
        incarnation,
        rows: appended,
        floor,
        head: 0,
        appended: 0,
    };
    for (index, after, batch, head) in &reads {
        model.check_batch(*after, &probes[*index].0, 7, batch, *head);
    }
    for (index, (kinds, filter)) in probes.iter().enumerate() {
        let expected = model.expected_from(floor, kinds);
        check(seen[index] == expected, 3, "coverage", || {
            format!(
                "paging {filter} by 7 while rows were appended saw {:?}, expected {expected:?}",
                seen[index]
            )
        });
    }
}
