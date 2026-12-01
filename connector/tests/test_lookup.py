import grpc

from kvferry_connector.lookup import LookupClient, LookupResult, apply_results


class _DeadlineExceeded(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.DEADLINE_EXCEEDED


def test_partial_hit_keeps_order_and_callbacks():
    calls = []

    def call(block_hashes, timeout):
        calls.append((list(block_hashes), timeout))
        table = {
            "a": LookupResult("a", True, 100, 64),
            "c": LookupResult("c", True, 300, 64),
        }
        return [table.get(h, LookupResult(h, False)) for h in block_hashes]

    client = LookupClient(call)
    results = client.lookup(["a", "b", "c"])

    assert [r.block_hash for r in results] == ["a", "b", "c"]
    assert [r.found for r in results] == [True, False, True]
    assert calls == [(["a", "b", "c"], 0.5)]

    found = []
    missing = []
    apply_results(results, found.append, missing.append)

    assert [r.block_hash for r in found] == ["a", "c"]
    assert [r.block_hash for r in missing] == ["b"]
    assert found[0].segment_offset == 100
    assert found[1].segment_offset == 300
    assert missing[0].segment_offset == 0 and missing[0].block_bytes == 0


def test_timeout_treats_all_as_miss_and_calls_once():
    calls = 0

    def call(block_hashes, timeout):
        nonlocal calls
        calls += 1
        raise TimeoutError("deadline exceeded")

    results = LookupClient(call).lookup(["a", "b"])

    assert calls == 1
    assert [(r.block_hash, r.found, r.segment_offset, r.block_bytes) for r in results] == [
        ("a", False, 0, 0),
        ("b", False, 0, 0),
    ]


def test_grpc_deadline_exceeded_treats_all_as_miss():
    calls = 0

    def call(block_hashes, timeout):
        nonlocal calls
        calls += 1
        raise _DeadlineExceeded()

    results = LookupClient(call).lookup(["a"])

    assert calls == 1
    assert [(r.block_hash, r.found) for r in results] == [("a", False)]


def test_all_missing():
    def call(block_hashes, timeout):
        return [LookupResult(h, False) for h in block_hashes]

    results = LookupClient(call).lookup(["x", "y"])

    assert [r.block_hash for r in results] == ["x", "y"]
    assert all(not r.found for r in results)


def test_empty_list_returns_empty_without_calling():
    calls = []

    def call(block_hashes, timeout):
        calls.append(block_hashes)
        return []

    assert LookupClient(call).lookup([]) == []
    assert calls == []