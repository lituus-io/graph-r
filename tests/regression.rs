// Author: spicyzhug@gmail.com
// Copyright: lituus-io, all rights reserved
//
//! The permanent index of fixed defects.
//!
//! Every bug that has ever escaped into this crate gets a named test here, with
//! a note on what broke and how it was found. The model-based proptest in
//! `proptest_model.rs` re-derives most of these generatively, but a generative
//! failure reports a shrunk op sequence, not a diagnosis — these tests turn each
//! one back into a sentence.
//!
//! Some defects are additionally pinned as unit tests next to the code that
//! owns them (noted per test). That is deliberate: the unit test guards the
//! function, this suite guards the behaviour a caller depends on.

#![cfg(feature = "store")] // the store is what these exercise
use graph_r::prelude::*;

fn doc<'a>(url: &'a str, hash: u64, pinned: bool) -> DocRecord<'a> {
    DocRecord {
        url,
        url_key: UrlKey::of(url),
        content_hash: hash,
        fetched_at_ms: 1_000,
        title: Some("T"),
        snippet: Some("S"),
        etag: Some("\"v1\""),
        pinned,
    }
}

// ---- overlay folding semantics --------------------------------------------

/// Found by the model proptest during development.
///
/// A pin is a retention decision made by a human; a re-crawl is a mechanical
/// event. An unpinned upsert of an already-pinned document silently cleared the
/// pin, so the next eviction sweep deleted a document the user had explicitly
/// asked to keep. Only an explicit unpin may clear a pin.
#[test]
fn an_unpinned_upsert_never_clears_an_existing_pin() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::create(dir.path(), Config::default()).unwrap();
    let url = "https://x.dev/keep";

    {
        let mut w = store.writer().unwrap();
        w.upsert_node(&doc(url, 1, true)).unwrap();
        w.commit().unwrap();
    }
    store.compact().unwrap(); // pin now lives in the base generation

    {
        let mut w = store.writer().unwrap();
        w.upsert_node(&doc(url, 2, false)).unwrap(); // re-crawl, content changed
        w.commit().unwrap();
    }
    assert!(
        store.snapshot().node(UrlKey::of(url)).unwrap().pinned(),
        "pin must survive a re-crawl"
    );

    // Across compaction too — the stickiness must be persisted, not just folded.
    store.compact().unwrap();
    assert!(
        store.snapshot().node(UrlKey::of(url)).unwrap().pinned(),
        "pin must survive compaction"
    );
}

/// Found by the model proptest during development.
///
/// An explicit unpin is the one thing that *does* clear a pin. The fix for the
/// test above must not overshoot into "a pin can never be removed".
#[test]
fn an_explicit_unpin_does_clear_the_pin() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::create(dir.path(), Config::default()).unwrap();
    let url = "https://x.dev/keep";

    {
        let mut w = store.writer().unwrap();
        w.upsert_node(&doc(url, 1, true)).unwrap();
        w.commit().unwrap();
    }
    store.compact().unwrap();

    {
        let mut w = store.writer().unwrap();
        assert!(w.set_pinned(UrlKey::of(url), false).unwrap(), "key exists, so this must stage");
        w.commit().unwrap();
    }
    assert!(!store.snapshot().node(UrlKey::of(url)).unwrap().pinned());
}

/// A pin staged against a key that does not exist must not lie in wait for a
/// future upsert to adopt it.
#[test]
fn pinning_an_unknown_key_stages_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::create(dir.path(), Config::default()).unwrap();
    let mut w = store.writer().unwrap();
    assert!(!w.set_pinned(UrlKey::of("https://x.dev/ghost"), true).unwrap());
    w.commit().unwrap();
    drop(w);
    assert!(
        store.snapshot().node(UrlKey::of("https://x.dev/ghost")).is_none(),
        "nothing was written"
    );
}

/// Found by the model proptest during development.
///
/// Freshness counters are history: how many times a source was checked, how many
/// times it actually changed, and when it last changed. A re-ingest used to
/// reset them to zero, which destroyed the signal the adaptive TTL is computed
/// from — every re-crawl made a well-understood document look brand new.
#[test]
fn freshness_history_survives_a_re_ingest() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::create(dir.path(), Config::default()).unwrap();
    let url = "https://x.dev/a";
    let key = UrlKey::of(url);

    {
        let mut w = store.writer().unwrap();
        w.upsert_node(&doc(url, 1, false)).unwrap();
        w.commit().unwrap();
    }
    // Three observations, one of which is a change.
    for (at, outcome) in
        [(2_000, Outcome::Unchanged), (3_000, Outcome::Changed), (4_000, Outcome::Unchanged)]
    {
        let mut w = store.writer().unwrap();
        w.touch(key, Touch { checked_at_ms: at, outcome, content_hash: None, etag: None }).unwrap();
        w.commit().unwrap();
    }
    // A NodeRef borrows its snapshot, so the snapshot has to outlive it.
    let last_change = {
        let snap = store.snapshot();
        let before = snap.node(key).unwrap();
        assert_eq!(before.checks, 3);
        assert_eq!(before.changes, 1);
        assert_eq!(before.last_change_ms, 3_000);
        before.last_change_ms
    };

    // Re-ingest the same document: the counters are history and must carry.
    {
        let mut w = store.writer().unwrap();
        w.upsert_node(&doc(url, 1, false)).unwrap();
        w.commit().unwrap();
    }
    let snap = store.snapshot();
    let after = snap.node(key).unwrap();
    assert_eq!(after.checks, 3, "checks are history, not per-generation state");
    assert_eq!(after.changes, 1, "changes are history");
    assert_eq!(after.last_change_ms, last_change, "last change stamp is history");
}

/// Found by the model proptest during development.
///
/// Touches fold last-wins in the overlay, so a `Touch` carries the node's whole
/// effective freshness state rather than a delta. When it did not, an
/// `Unchanged` check landing after a `Changed` one erased the hash and ETag the
/// change had observed — and the next conditional request went out with no
/// validator, re-downloading a body that had not moved.
#[test]
fn an_unchanged_touch_does_not_erase_the_hash_or_etag_of_a_prior_change() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::create(dir.path(), Config::default()).unwrap();
    let url = "https://x.dev/a";
    let key = UrlKey::of(url);

    {
        let mut w = store.writer().unwrap();
        w.upsert_node(&doc(url, 1, false)).unwrap();
        w.commit().unwrap();
    }
    // A change observes a new body and a new validator…
    {
        let mut w = store.writer().unwrap();
        assert!(w
            .touch(
                key,
                Touch {
                    checked_at_ms: 2_000,
                    outcome: Outcome::Changed,
                    content_hash: Some(0xDEAD_BEEF),
                    etag: Some("\"v2\""),
                },
            )
            .unwrap());
        w.commit().unwrap();
    }
    // …and an unchanged check follows, carrying no hash and no validator of its
    // own. Both land in the same uncompacted overlay, where touches fold
    // last-wins, so the second op has to carry the first's observations forward.
    {
        let mut w = store.writer().unwrap();
        assert!(w
            .touch(
                key,
                Touch {
                    checked_at_ms: 3_000,
                    outcome: Outcome::Unchanged,
                    content_hash: None,
                    etag: None,
                },
            )
            .unwrap());
        w.commit().unwrap();
    }

    let snap = store.snapshot();
    let n = snap.node(key).unwrap();
    assert_eq!(
        n.content_hash, 0xDEAD_BEEF,
        "the observed hash must survive a later unchanged check"
    );
    assert_eq!(n.etag, Some("\"v2\""), "the observed etag must survive a later unchanged check");
    assert_eq!(n.checks, 2, "both observations must be counted");
    assert_eq!(n.changes, 1);
}

/// Not a fixed defect -- a constraint worth pinning, found while writing the
/// test above.
///
/// `touch` computes the node's next freshness state from the *committed* store,
/// so a node that exists only as a staged upsert is not yet visible to it and
/// the touch is refused (`Ok(false)`) rather than silently recording freshness
/// against a document that may never be committed. Callers must commit the
/// upsert first; the link-r bridge already does.
///
/// The same rule means two touches of one key inside a single uncommitted batch
/// do not accumulate -- the second is computed from pre-batch state and wins.
/// Threading one snapshot through the writer's staging batch would remove this
/// sharp edge; it is deferred rather than changed under a release.
#[test]
fn touch_requires_a_committed_node() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::create(dir.path(), Config::default()).unwrap();
    let url = "https://x.dev/fresh";
    let key = UrlKey::of(url);

    let mut w = store.writer().unwrap();
    w.upsert_node(&doc(url, 1, false)).unwrap(); // staged, not committed
    let recorded = w
        .touch(
            key,
            Touch {
                checked_at_ms: 2_000,
                outcome: Outcome::Unchanged,
                content_hash: None,
                etag: None,
            },
        )
        .unwrap();
    assert!(!recorded, "a touch against an uncommitted node must report that it did nothing");
}

/// Found by the model proptest during development.
///
/// A `Remove` discards a document's history. A later upsert of the same URL is a
/// *new* document that happens to reuse the address — it must not silently
/// inherit the removed node's edges, segments, pin, or counters from a base
/// generation that has not been compacted away yet.
#[test]
fn a_remove_severs_base_history_for_a_resurrected_key() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::create(dir.path(), Config::default()).unwrap();
    let url = "https://x.dev/a";
    let key = UrlKey::of(url);

    {
        let mut w = store.writer().unwrap();
        w.upsert_node(&doc(url, 1, true)).unwrap();
        w.set_segments(
            key,
            &[SegmentRecord { label: "Old", byte_range: None, depth: 1, importance: 5 }],
        )
        .unwrap();
        w.set_edges(key, &[(UrlKey::of("https://x.dev/other"), EdgeType::Link, 65_535)]);
        w.touch(
            key,
            Touch {
                checked_at_ms: 2_000,
                outcome: Outcome::Changed,
                content_hash: Some(2),
                etag: None,
            },
        )
        .unwrap();
        w.commit().unwrap();
    }
    store.compact().unwrap(); // history is now in the base generation

    {
        let mut w = store.writer().unwrap();
        w.remove(key).unwrap();
        w.upsert_node(&doc(url, 99, false)).unwrap(); // resurrect, same address
        w.commit().unwrap();
    }

    let snap = store.snapshot();
    let n = snap.node(key).unwrap();
    assert_eq!(n.content_hash, 99, "the resurrected document is the new one");
    assert!(!n.pinned(), "a removed node's pin must not be inherited");
    assert_eq!(n.checks, 0, "a removed node's counters must not be inherited");
    assert_eq!(n.changes, 0);
    assert!(snap.segments(key).is_empty(), "a removed node's segments must not be inherited");
    let mut it = snap.neighbors(key);
    assert!(
        graph_r::traverse::LendingIterator::next(&mut it).is_none(),
        "a removed node's edges must not be inherited"
    );
}

// ---- decoder hardening ----------------------------------------------------

/// Found by fuzzing `decode_postings`.
///
/// Postings are ascending node ids stored as deltas. The accumulator added the
/// delta without checking, so a crafted second delta of `u64::MAX` wrapped and
/// produced a descending, in-bounds-looking id — corrupting a query's candidate
/// set from a file that passed every checksum. Also pinned as a unit test beside
/// the decoder in `src/format/base.rs`.
#[test]
fn a_hostile_postings_delta_cannot_wrap_the_accumulator() {
    let mut hostile = Vec::new();
    graph_r::bytesio::put_varint(&mut hostile, 1);
    graph_r::bytesio::put_varint(&mut hostile, u64::MAX);
    assert!(graph_r::format::base::decode_postings(&hostile).is_err());
}

// ---- determinism and growth -----------------------------------------------

/// The headline anti-bloat assertion, and the reason compaction is specified as
/// byte-reproducible rather than merely correct.
///
/// Re-compacting unchanged state must produce a byte-identical base. If it does
/// not, every no-op refresh cycle rewrites the file, a content-addressed cache
/// of it misses forever, and the store grows without the graph changing. Fifty
/// rounds is far past any plausible one-off nondeterminism (hash iteration
/// order, timestamps, allocation addresses).
#[test]
fn fifty_no_op_compactions_are_byte_identical() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::create(dir.path(), Config::default()).unwrap();
    {
        let mut w = store.writer().unwrap();
        for i in 0..32u64 {
            let url = format!("https://x.dev/p{i}");
            w.upsert_node(&doc(&url, i, i % 4 == 0)).unwrap();
            w.set_segments(
                UrlKey::of(&url),
                &[SegmentRecord {
                    label: "Install > Linux",
                    byte_range: Some((0, 10)),
                    depth: 1,
                    importance: 100,
                }],
            )
            .unwrap();
            let targets: Vec<(UrlKey, EdgeType, u16)> = (0..4u64)
                .map(|j| {
                    (
                        UrlKey::of(&format!("https://x.dev/p{}", (i + j + 1) % 32)),
                        EdgeType::Link,
                        65_535,
                    )
                })
                .collect();
            w.set_edges(UrlKey::of(&url), &targets);
        }
        w.commit().unwrap();
    }
    store.compact().unwrap();

    let base_path = dir.path().join("graph.base");
    let first = std::fs::read(&base_path).unwrap();
    assert!(!first.is_empty());

    // Exactly three things may legitimately differ between two compactions of
    // identical state, and all three are the generation counter or a checksum
    // covering it:
    //   - byte 32..40   the `generation` field, which must increment
    //   - byte 120..128 the header checksum, which covers `generation`
    //   - the last 8 bytes, the whole-file trailer checksum
    // Everything in between -- the section directory (including every per-section
    // content checksum) and every section payload -- must be identical. That is
    // the property that matters: no content drift means no growth, and a
    // content-addressed cache of the sections stays valid across a no-op sync.
    const HEADER_LEN: usize = 128;
    const TRAILER_LEN: usize = 8;
    let body = |b: &[u8]| b[HEADER_LEN..b.len() - TRAILER_LEN].to_vec();
    let first_body = body(&first);

    for round in 0..50 {
        store.compact().unwrap();
        let again = std::fs::read(&base_path).unwrap();
        assert_eq!(
            again.len(),
            first.len(),
            "round {round}: base size drifted, so the store grows on no-op syncs"
        );
        assert_eq!(
            body(&again),
            first_body,
            "round {round}: recompacting unchanged state produced different section bytes"
        );
    }
}

/// A no-op compaction must not invent work either: the live document count and
/// every document's identity stay put across repeated compaction.
#[test]
fn repeated_compaction_preserves_the_live_set() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::create(dir.path(), Config::default()).unwrap();
    {
        let mut w = store.writer().unwrap();
        for i in 0..8u64 {
            let url = format!("https://x.dev/p{i}");
            w.upsert_node(&doc(&url, i, false)).unwrap();
        }
        w.commit().unwrap();
    }
    store.compact().unwrap();
    let expected = store.snapshot().len();
    assert_eq!(expected, 8);

    for _ in 0..10 {
        store.compact().unwrap();
        assert_eq!(store.snapshot().len(), expected);
    }
}

// ---- independent review, 2026-10 -------------------------------------------

fn put(store: &Store, url: &str) {
    let mut w = store.writer().unwrap();
    w.upsert_node(&doc(url, 1, false)).unwrap();
    w.commit().unwrap();
}

/// Review finding 1. Compaction renames the base, then the log. A reader that
/// mapped the old base and read the new log reported a healthy store as
/// `Corrupt`. Readers now re-read across the window and, if the state
/// persists, say `Busy` — never `Corrupt`. A writer (which holds the lock, so
/// nothing can compact under it) still treats it as damage.
#[test]
fn a_reader_caught_mid_compaction_is_busy_never_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::create(dir.path(), Config::default()).unwrap();
    put(&store, "https://x.dev/a");
    let reader = Store::open_read_only(dir.path()).unwrap();
    let old_base = std::fs::read(dir.path().join(graph_r::store::BASE_FILE)).unwrap();
    store.compact().unwrap();
    let new_base = std::fs::read(dir.path().join(graph_r::store::BASE_FILE)).unwrap();
    // Freeze the window: the new log beside the old base.
    // Replaced the way compaction replaces it (rename): Windows refuses to
    // truncate a file another handle has mapped.
    graph_r::fsio::write_atomic(&dir.path().join(graph_r::store::BASE_FILE), &[&old_base]).unwrap();
    let busy = |e: Error| assert!(matches!(e, Error::Busy { .. }), "{e:?}");
    busy(Store::open_read_only(dir.path()).unwrap_err());
    busy(reader.reload_if_stale().unwrap_err());
    // The rename lands: the same handles carry on.
    graph_r::fsio::write_atomic(&dir.path().join(graph_r::store::BASE_FILE), &[&new_base]).unwrap();
    assert!(reader.reload_if_stale().unwrap());
    assert_eq!(reader.generation(), store.generation());
    assert!(Store::open_read_only(dir.path()).is_ok());
    drop(store);
    // Replaced the way compaction replaces it (rename): Windows refuses to
    // truncate a file another handle has mapped.
    graph_r::fsio::write_atomic(&dir.path().join(graph_r::store::BASE_FILE), &[&old_base]).unwrap();
    assert!(matches!(Store::open(dir.path()).unwrap_err(), Error::Corrupt { .. }));
}

/// Review finding 2. With every ring slot pinned, a compaction writes its base
/// and returns `Busy` without installing it; the retry numbered its base from
/// the served (older) generation and reused the number. A reader that loaded
/// the first base kept it ("same generation") and skipped ops by count.
#[test]
fn a_generation_number_is_never_reused_and_readers_miss_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::create(dir.path(), Config::default()).unwrap();
    put(&store, "https://x.dev/0");
    // Pin every slot: a snapshot per generation.
    let s1 = store.snapshot();
    store.compact().unwrap();
    let s2 = store.snapshot();
    store.compact().unwrap();
    let s3 = store.snapshot();
    store.compact().unwrap();
    let s4 = store.snapshot();
    let served = store.generation();
    put(&store, "https://x.dev/1");
    assert!(matches!(store.compact().unwrap_err(), Error::Busy { .. }), "ring is full");
    let reader = Store::open_read_only(dir.path()).unwrap();
    let first = reader.generation();
    assert!(first > served, "the durable base is newer than the served one");
    put(&store, "https://x.dev/2");
    assert!(matches!(store.compact().unwrap_err(), Error::Busy { .. }));
    put(&store, "https://x.dev/3");
    assert!(reader.reload_if_stale().unwrap());
    assert!(reader.generation() > first, "a second base gets a new number");
    drop((s1, s2, s3, s4));
    for i in 0..4 {
        let url = format!("https://x.dev/{i}");
        assert!(reader.snapshot().node(UrlKey::of(&url)).is_some(), "reader misses {url}");
        assert!(store.snapshot().node(UrlKey::of(&url)).is_some(), "writer misses {url}");
    }
    store.compact().unwrap();
    assert!(reader.reload_if_stale().unwrap());
    assert_eq!(reader.len(), 4);
}

/// Review finding 3. A growing log was re-read and re-replayed whole on every
/// reload; now only the appended frames are read. Many small appends must
/// still converge to exactly what a fresh open sees.
#[test]
fn reloads_follow_a_growing_log_incrementally() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::create(dir.path(), Config::default()).unwrap();
    store.set_compact_inline(false);
    let reader = Store::open_read_only(dir.path()).unwrap();
    for i in 0..50 {
        put(&store, &format!("https://x.dev/{i}"));
        if i % 7 == 0 {
            assert!(reader.reload_if_stale().unwrap());
            assert!(!reader.reload_if_stale().unwrap(), "unchanged: nothing new");
        }
    }
    reader.reload_if_stale().unwrap();
    assert_eq!(reader.len(), 50);
    assert_eq!(reader.len(), Store::open_read_only(dir.path()).unwrap().len());
}

/// Review finding 4. `reload_image` published into the single-producer
/// overlay without a guard, so two threads could race it; a writable handle
/// could race its own writer. Reloads are now one at a time per handle, and a
/// no-op on writable handles.
#[test]
fn reloads_are_one_at_a_time_and_writers_ignore_them() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::create(dir.path(), Config::default()).unwrap();
    store.set_compact_inline(false);
    let base = std::fs::read(dir.path().join(graph_r::store::BASE_FILE)).unwrap();
    let image = Store::open_image(base.into(), &[]).unwrap();
    for i in 0..20 {
        put(&store, &format!("https://x.dev/{i}"));
    }
    let wal = std::fs::read(dir.path().join(graph_r::store::WAL_FILE)).unwrap();
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| image.reload_image(None, &wal).unwrap());
        }
    });
    assert_eq!(image.len(), 20, "each op published exactly once");
    assert!(!store.reload_if_stale().unwrap());
    assert!(!store.reload_image(None, &wal).unwrap());
}

/// Review finding 5. An empty log (external truncation) was accepted by a
/// writable open; the next commit appended frames to a headerless file and
/// the store could never be opened again.
#[test]
fn an_empty_log_is_repaired_on_writable_open() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::create(dir.path(), Config::default()).unwrap();
    put(&store, "https://x.dev/a");
    store.compact().unwrap();
    drop(store);
    std::fs::write(dir.path().join(graph_r::store::WAL_FILE), b"").unwrap();
    let store = Store::open(dir.path()).unwrap();
    put(&store, "https://x.dev/b");
    drop(store);
    let store = Store::open(dir.path()).unwrap();
    assert_eq!(store.len(), 2);
}

/// Found live (crab-describe on a real warehouse). A touch staged after an
/// upsert of the same node in one batch computed its full state from the
/// last commit, so the overlay's last-wins fold restored the *old* content
/// hash over the new upsert: the node silently kept stale content identity.
#[test]
fn a_touch_after_an_upsert_in_one_batch_keeps_the_new_hash() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::create(dir.path(), Config::default()).unwrap();
    {
        let mut w = store.writer().unwrap();
        w.upsert_node(&doc("https://x.dev/a", 1, false)).unwrap();
        w.commit().unwrap();
    }
    let mut w = store.writer().unwrap();
    w.upsert_node(&doc("https://x.dev/a", 2, false)).unwrap();
    let touch =
        Touch { checked_at_ms: 9_000, outcome: Outcome::Changed, content_hash: None, etag: None };
    assert!(w.touch(UrlKey::of("https://x.dev/a"), touch).unwrap());
    w.commit().unwrap();
    drop(w);
    let n = store.snapshot().node(UrlKey::of("https://x.dev/a")).unwrap().content_hash;
    assert_eq!(n, 2);
    store.compact().unwrap();
    assert_eq!(store.snapshot().node(UrlKey::of("https://x.dev/a")).unwrap().content_hash, 2);
}

/// Found while exposing attributes to Python. Each attribute value is capped
/// at `MAX_ATTR_LEN` (256 KiB) but a whole `SetAttrs` op was not, so four
/// large values encoded a WAL frame over `MAX_FRAME` (1 MiB). The commit
/// succeeded and the attributes read back, but replay treats an oversized
/// frame as a torn tail: the next writable open truncated the log there,
/// silently discarding that commit and every later one. The op as a whole
/// must fit one frame, and is refused before staging when it would not.
#[test]
fn attributes_that_cannot_fit_one_log_frame_are_refused_not_lost_on_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let url = "https://x.dev/a";
    let big = "x".repeat(graph_r::writer::MAX_ATTR_LEN);
    {
        let store = Store::create(dir.path(), Config::default()).unwrap();
        let mut w = store.writer().unwrap();
        w.upsert_node(&doc(url, 1, false)).unwrap();
        w.commit().unwrap();
        let four: Vec<(u8, &str)> = (0..4).map(|k| (k, big.as_str())).collect();
        assert!(
            matches!(w.set_attrs(UrlKey::of(url), &four), Err(Error::Format { .. })),
            "an op over one frame must be refused"
        );
        // Three maximal values still fit, and a later commit follows them.
        let three: Vec<(u8, &str)> = (0..3).map(|k| (k, big.as_str())).collect();
        w.set_attrs(UrlKey::of(url), &three).unwrap();
        w.commit().unwrap();
        w.upsert_node(&doc("https://x.dev/b", 2, false)).unwrap();
        w.commit().unwrap();
    }
    let store = Store::open(dir.path()).unwrap();
    assert_eq!(store.len(), 2, "no commit after the attributes was lost");
    let snap = store.snapshot();
    assert_eq!(snap.attr(UrlKey::of(url), 2).map(str::len), Some(graph_r::writer::MAX_ATTR_LEN));
}

// ---- 0.6: a transaction is one record --------------------------------------

/// Every file in `dir` with its bytes: what "unchanged on disk" compares.
fn files(dir: &std::path::Path) -> Vec<(String, Vec<u8>)> {
    let mut v: Vec<(String, Vec<u8>)> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            (e.file_name().to_string_lossy().into_owned(), std::fs::read(e.path()).unwrap())
        })
        .collect();
    v.sort();
    v
}

/// A 0.6 store holding two committed documents, its handle dropped.
fn store_with_two(dir: &std::path::Path) {
    let store = Store::create(dir, Config::default()).unwrap();
    put(&store, "https://x.dev/a");
    put(&store, "https://x.dev/b");
}

/// Every way of opening `dir` must fail with `want` and leave every file
/// byte-identical: a log this build cannot read is refused, never repaired.
fn refused_untouched(dir: &std::path::Path, want: fn(&Error) -> bool) {
    let before = files(dir);
    let opens: [graph_r::Result<Store>; 4] = [
        Store::open(dir),
        Store::open_cfg(dir, Config::default()),
        Store::open_or_create(dir, Config::default()),
        Store::open_read_only(dir),
    ];
    for (i, opened) in opens.into_iter().enumerate() {
        match opened {
            Err(e) if want(&e) => {}
            other => panic!("opener {i}: refused with the wrong outcome: {other:?}"),
        }
    }
    assert_eq!(files(dir), before, "a refused log was rewritten");
}

/// 0.5.1's repair rewrote any log it could not take for current, so a log
/// beside a base of this format had to be refused before repair, whatever
/// it holds: a log of the previous format...
#[test]
fn a_current_base_with_a_version_2_log_is_refused_untouched() {
    let dir = tempfile::tempdir().unwrap();
    store_with_two(dir.path());
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/store_v042")
        .join(graph_r::store::WAL_FILE);
    std::fs::copy(fixture, dir.path().join(graph_r::store::WAL_FILE)).unwrap();
    refused_untouched(dir.path(), |e| matches!(e, Error::Version { found: 2, supported: 3 }));
}

/// ...a log of a later generation than its base (under the lock, damage;
/// without it, a compaction in flight)...
#[test]
fn a_current_base_with_a_foreign_generation_log_is_refused_untouched() {
    let dir = tempfile::tempdir().unwrap();
    store_with_two(dir.path());
    let path = dir.path().join(graph_r::store::WAL_FILE);
    let mut raw = std::fs::read(&path).unwrap();
    let header = graph_r::format::wal::encode_header(99, 0);
    raw[..graph_r::format::wal::HEADER_LEN].copy_from_slice(&header);
    std::fs::write(&path, &raw).unwrap();
    refused_untouched(dir.path(), |e| matches!(e, Error::Corrupt { .. } | Error::Busy { .. }));
}

/// ...or a record whose checksum holds but whose contents do not, which is
/// how a tampered or mis-written commit looks. 0.5.1 cut such a frame as a
/// torn tail, silently dropping every commit after it.
#[test]
fn a_corrupt_record_is_refused_untouched_never_cut() {
    let dir = tempfile::tempdir().unwrap();
    store_with_two(dir.path());
    let path = dir.path().join(graph_r::store::WAL_FILE);
    let mut raw = std::fs::read(&path).unwrap();
    let first = graph_r::format::wal::HEADER_LEN;
    let len = u32::from_le_bytes(raw[first..first + 4].try_into().unwrap()) as usize;
    let rec = &mut raw[first..first + len];
    rec[32 + 4] = 7; // an op kind this format does not have
    let mut h = graph_r::hash::Hasher::new();
    h.update(&rec[..24]);
    h.update(&rec[32..]);
    let sum = h.digest64();
    rec[24..32].copy_from_slice(&sum.to_le_bytes());
    std::fs::write(&path, &raw).unwrap();
    // The first record starts right after the 64-byte header.
    refused_untouched(
        dir.path(),
        |e| matches!(e, Error::Corrupt { message } if message.contains("record at byte 64")),
    );
}

// ---- 0.6.2 -----------------------------------------------------------------

/// Found by review of 0.6.1.
///
/// A record failing its checksum was taken for a torn tail wherever it lay,
/// so one flipped bit in the middle of the log made the next writable open
/// cut the log there and return `Ok`: every later commit, each acknowledged
/// as durable, was dropped without a word (and a read-only open quietly
/// served the prefix). A tear is only ever the end of the log; damage with a
/// whole record after it is corruption, reported and never cut.
#[test]
fn damage_before_a_committed_record_is_refused_untouched_never_cut() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join(graph_r::store::WAL_FILE);
    let mut ends = Vec::new();
    {
        let store = Store::create(dir.path(), Config::default()).unwrap();
        for i in 0..5 {
            put(&store, &format!("https://x.dev/{i}"));
            ends.push(std::fs::metadata(&wal).unwrap().len() as usize);
        }
    }
    let clean = std::fs::read(&wal).unwrap();
    // One bit, in each of the first four records in turn: a later record
    // still stands, so each is damage.
    for r in 0..4 {
        let start = if r == 0 { graph_r::format::wal::HEADER_LEN } else { ends[r - 1] };
        for at in [start, start + 9, start + 40, ends[r] - 1] {
            let mut bad = clean.clone();
            bad[at] ^= 0x01;
            std::fs::write(&wal, &bad).unwrap();
            refused_untouched(
                dir.path(),
                |e| matches!(e, Error::Corrupt { message } if message.contains("a committed record follows")),
            );
        }
    }
    // The same bit in the last record is a torn tail, as before: that
    // transaction is absent whole and the four before it are served.
    let mut torn = clean.clone();
    torn[ends[3] + 40] ^= 0x01;
    std::fs::write(&wal, &torn).unwrap();
    assert_eq!(Store::open_read_only(dir.path()).unwrap().len(), 4);
    let store = Store::open(dir.path()).unwrap();
    assert_eq!(store.len(), 4);
    assert_eq!(std::fs::metadata(&wal).unwrap().len() as usize, ends[3], "the tear is cut");
    put(&store, "https://x.dev/after");
    assert_eq!(Store::open(dir.path()).unwrap().len(), 5);
}

/// Found by review of 0.6.1.
///
/// A transaction closure runs under the handle's writer mutex. A panic in it
/// poisoned the mutex, and every later `writer()`, `transact()` or
/// `compact()` on that handle failed with `Corrupt("writer mutex poisoned")`
/// although nothing on disk was damaged. The handle now carries on, and the
/// panicked transaction leaves none of its ops staged.
#[test]
fn a_panic_in_a_transaction_does_not_disable_the_handle() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::create(dir.path(), Config::default()).unwrap();
    put(&store, "https://x.dev/a");
    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = store.transact(|t| -> graph_r::Result<()> {
            t.upsert_node(&doc("https://x.dev/half", 1, false))?;
            panic!("the caller's closure panics");
        });
    }));
    assert!(caught.is_err());
    put(&store, "https://x.dev/b");
    store.transact(|t| t.upsert_node(&doc("https://x.dev/c", 1, false))).unwrap();
    store.compact().unwrap();
    let snap = store.snapshot();
    assert_eq!(snap.len(), 3);
    assert!(snap.node(UrlKey::of("https://x.dev/half")).is_none(), "the panicked ops are gone");
    drop(snap);
    assert_eq!(Store::open(dir.path()).unwrap().len(), 3);
}

/// 0.6.2 finds a key's staged upsert by lookup instead of walking the batch
/// (a touch or pin per document made a large batch quadratic). The lookup
/// must forget what an aborted transaction staged, and follow the newest
/// upsert of a key.
#[test]
fn a_pin_or_touch_never_sees_an_aborted_transactions_upsert() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::create(dir.path(), Config::default()).unwrap();
    let (kept, gone) = ("https://x.dev/kept", "https://x.dev/gone");
    put(&store, kept);
    let aborted = store.transact(|t| -> graph_r::Result<()> {
        t.upsert_node(&doc(gone, 1, false))?;
        assert!(t.set_pinned(UrlKey::of(gone), true)?, "staged in this block");
        Err(Error::ReadOnly)
    });
    assert!(aborted.is_err());
    let mut w = store.writer().unwrap();
    assert!(!w.set_pinned(UrlKey::of(gone), true).unwrap(), "the abort dropped its upsert");
    // Two upserts of one key in a batch: the touch carries the second's hash.
    w.upsert_node(&doc(kept, 7, false)).unwrap();
    w.upsert_node(&doc(kept, 8, false)).unwrap();
    let t =
        Touch { checked_at_ms: 2_000, outcome: Outcome::Unchanged, content_hash: None, etag: None };
    assert!(w.touch(UrlKey::of(kept), t).unwrap());
    w.commit().unwrap();
    drop(w);
    assert_eq!(store.snapshot().node(UrlKey::of(kept)).unwrap().content_hash, 8);
    assert!(store.snapshot().node(UrlKey::of(gone)).is_none());
}

/// Found by review of 0.6.1.
///
/// Posting ids are decoded lazily and were bounded only by the length of a
/// per-thread scoring buffer, which a larger store queried earlier on the
/// same thread leaves longer than this base's node table. A base whose
/// checksums hold but whose postings name a node past the table (only a
/// crafted file: an image fetched from a bucket, say) then indexed out of
/// bounds and panicked, which in the wheel ends the interpreter.
#[test]
fn a_posting_past_the_node_table_is_ignored_not_indexed() {
    use graph_r::format::base::{BaseDir, BaseWriter, LexRec, SectionKind, LEX_LEN};
    let big = tempfile::tempdir().unwrap();
    let big_store = Store::create(big.path(), Config::default()).unwrap();
    for i in 0..300 {
        put(&big_store, &format!("https://big.dev/zebra/{i}"));
    }
    big_store.compact().unwrap();
    assert!(!big_store.snapshot().query("zebra", &QueryOpts::default()).is_empty());

    let dir = tempfile::tempdir().unwrap();
    let store = Store::create(dir.path(), Config::default()).unwrap();
    put(&store, "https://x.dev/zebra");
    store.compact().unwrap();
    let bytes = std::fs::read(dir.path().join(graph_r::store::BASE_FILE)).unwrap();
    let parsed = BaseDir::parse(&bytes).unwrap();
    // Point "zebra"'s first posting at node 127 of a one-node base, then
    // write the file out again with every checksum recomputed.
    let lex = parsed.section(&bytes, SectionKind::Lexicon);
    let hash = graph_r::hash::xxh3_64(b"zebra");
    let rec = lex
        .chunks_exact(LEX_LEN)
        .map(LexRec)
        .find(|r| r.token_hash() == hash)
        .expect("zebra is in the lexicon");
    let mut postings = parsed.section(&bytes, SectionKind::Postings).to_vec();
    postings[rec.postings_off() as usize] = 127;
    let mut w = BaseWriter::new(parsed.header);
    for kind in [
        SectionKind::Nodes,
        SectionKind::Segs,
        SectionKind::EdgeIndex,
        SectionKind::Edges,
        SectionKind::Labels,
        SectionKind::Lexicon,
        SectionKind::Postings,
        SectionKind::InEdgeIndex,
        SectionKind::InEdges,
        SectionKind::AttrIndex,
        SectionKind::Attrs,
        SectionKind::Blobs,
        SectionKind::Ranks,
        SectionKind::LexOrder,
        SectionKind::Trigrams,
        SectionKind::TriPostings,
    ] {
        let section = if kind == SectionKind::Postings {
            postings.clone()
        } else {
            parsed.section(&bytes, kind).to_vec()
        };
        w.add_section(kind, section);
    }
    let hostile = Store::open_image(bytes::Bytes::from(w.finish()), &[]).unwrap();
    assert!(hostile.snapshot().query("zebra", &QueryOpts::default()).is_empty());
}

/// `Durability::Batch` synced the log only every n commits and had no way
/// to make the last few durable on demand.
#[test]
fn flush_is_available_whatever_the_durability() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config { durability: Durability::Batch(64), ..Config::default() };
    let store = Store::create(dir.path(), cfg).unwrap();
    put(&store, "https://x.dev/a");
    store.flush().unwrap();
    assert_eq!(Store::open(dir.path()).unwrap().len(), 1);
    assert!(matches!(Store::open_read_only(dir.path()).unwrap().flush(), Err(Error::ReadOnly)));
}
