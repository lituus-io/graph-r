"""Defects fixed in 0.6.2 (see CHANGELOG)."""
import gc

import graph_r
import pytest


def test_a_block_dropped_without_exiting_frees_the_store(tmp_path):
    """A transaction entered by hand and dropped never ran `__exit__`, and
    the store's write gate stayed shut: every later write on the handle
    failed until the store was reopened."""
    store = graph_r.Store.create(str(tmp_path / "kb"), lock_wait=0.2)
    tx = store.transaction()
    tx.__enter__()
    tx.add("https://x.dev/staged", content_hash=1)
    del tx
    gc.collect()
    store.add("https://x.dev/a", content_hash=1)
    with store.transaction() as tx:
        tx.add("https://x.dev/b", content_hash=2)
    assert set(store.urls()) == {"https://x.dev/a", "https://x.dev/b"}


def test_busy_is_a_typed_graph_r_error():
    assert issubclass(graph_r.BusyError, graph_r.GraphRError)
    assert not issubclass(graph_r.BusyError, graph_r.LockedError)


def test_a_read_only_open_reads_what_a_writer_committed(tmp_path):
    path = str(tmp_path / "kb")
    writer = graph_r.Store.create(path)
    writer.add("https://x.dev/a", content_hash=1)
    reader = graph_r.Store.open_read_only(path)
    assert len(reader) == 1
    with pytest.raises(graph_r.GraphRError):
        reader.add("https://x.dev/b", content_hash=2)
