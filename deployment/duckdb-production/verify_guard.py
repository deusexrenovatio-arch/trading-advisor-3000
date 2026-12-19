import json
from dataclasses import make_dataclass
from uuid import uuid4

import pytest
from guard_proof import MODE, PHASES, REVALIDATION, guard_proof, token


@pytest.mark.parametrize(
    "fault",
    [
        "ok",
        "revalidation",
        "mixed",
        "missing",
        "reject",
        "attempt",
        "revision",
        "checks",
        "consumer",
        "seal",
        "output",
        "binding",
    ],
)
def test_guard(tmp_path, fault):
    def put(path, obj):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(obj))

    def gen(m):
        put(tmp_path / "generations" / (token(m) + ".json"), m)
        return token(m)

    before, day, attempt, sha = (
        dict(compact={}, db_sha256="b" * 64),
        "2026-12-21",
        str(uuid4()),
        "b" * 64,
    )
    prior, old = gen(before), dict(revision=13, engine="duckdb", binding_sha256="c" * 64)
    put(tmp_path / "accepted" / prior / "selected.json", old)
    put(tmp_path / "accepted" / prior / "physical.json", dict(bytes=1, sha256=sha))
    op = dict(intent=dict(chain=dict(attempt=attempt, parent=prior, day=day, input="packet")))
    rows = {str(i): i for i in range(34)}
    base = dict(
        previous=prior,
        session=day,
        input_id="packet",
        data="data",
        rows=rows,
        checks={str(i): "pass" for i in range(8)},
    )
    src = gen(dict(base, operation=op, operation_token=token(op)))
    tables = {k: dict(rows=v) for k, v in rows.items()}
    compact = dict(source=src, signature=token(tables))
    plan = dict(head=prior, selection=old, before={}, target=compact, reverse=fault == "seal")
    m = dict(
        base,
        compact=compact,
        action=dict(kind="night", intent=token(plan)),
        db="market.duckdb",
        db_sha256="d" * 64,
    )
    head, selected = gen(m), dict(old, revision=14, binding_sha256="e" * 64)
    folder = tmp_path / "accepted" / head
    put(folder / "selected.json", selected)
    put(
        folder / "published.json",
        dict(id=head, source=src, parent=prior, session=day, binding="e" * 64),
    )
    put(
        folder / "native-consumer.json",
        dict(compact, tables=tables, snapshot=prior if fault == "consumer" else head),
    )
    doc = dict(
        research=dict(snapshot_id=head),
        data=dict(snapshot_id="data"),
        tables=list(rows),
        catalogs=dict(market_current=dict(sha256="d" * 64)),
    )
    expected = dict(head=prior, revision=13, sha256=sha, size=1, attempt=attempt, day=day)
    order = PHASES if fault not in {"revalidation", "mixed"} else REVALIDATION
    if fault == "mixed":
        order = PHASES[:1] + REVALIDATION[1:]
    calls = [dict(stage=s, bytes=1, sha256=sha) for s in ["admission", *order]]
    guest = [
        dict(c, nonce=i, session=sha, number=i, mode=MODE, eof=True, buffer_bytes=2**21)
        for i, c in enumerate(calls[1:], 1)
    ]
    rec = dict(
        stage="commit_duckdb_publication.before_write",
        writer_authorized=False,
        requires_fenced_rehash=True,
    )
    host = dict(
        expected,
        mode=MODE,
        generation=prior,
        session=sha,
        failed=None,
        handoff=True,
        handoff_record=rec,
        active=False,
        ntfs_reserve_held=False,
        sha_reuse_allowed=False,
        guest_confirmation_pending=False,
        remote_checks=6,
        guest_full_checks=6,
        full_checks=7,
        full_bytes=7,
        guest_full_bytes=6,
        checks=calls,
        guest_checks=guest,
    )
    if fault == "checks":
        guest.pop()
    if fault == "attempt":
        host["attempt"] = expected["attempt"] = str(uuid4())
    if fault == "revision":
        host["revision"] = expected["revision"] = 12
    if fault != "missing":
        put(
            tmp_path / "proofs" / "archive" / "guard.json",
            dict(
                publication=[
                    dict(event="reader_parent", session=sha, sha256=sha),
                    dict(event="native_parent", session=sha, binding=old["binding_sha256"]),
                    dict(event="handoff", session=sha),
                    dict(event="writer_parent", session=sha, sha256=sha),
                    dict(event="writer_output", session=sha, sha256=m["db_sha256"]),
                    dict(
                        event="reader_output",
                        session=sha,
                        sha256=sha if fault == "output" else m["db_sha256"],
                    ),
                    dict(
                        event="native_output",
                        session=sha,
                        routes=sorted(rows),
                        binding=sha if fault == "binding" else selected["binding_sha256"],
                    ),
                ],
                policy=MODE,
                accepted=fault != "reject",
                expected=expected,
                host=host,
                expected_remote_checks=6,
            ),
        )
    args = (
        tmp_path,
        tmp_path,
        make_dataclass("Selection", selected.keys())(**selected),
        head,
        m,
        doc,
    )
    if fault in {"ok", "revalidation"}:
        guard_proof(*args)
    else:
        with pytest.raises(ValueError, match="operator reconciliation"):
            guard_proof(*args)


def test_child_tamper_and_parent_mismatch(tmp_path):
    from pricing import encode, receipt, verify

    def stamp(p):
        return (p.stat().st_size, p.stat().st_mtime_ns)

    for name in ("checks.json", "money.duckdb"):
        (tmp_path / name).write_bytes(b"good")
    parent = dict(revision=13, app_sha256="b" * 64)
    (tmp_path / "receipt.json").write_bytes(encode(receipt(parent, tmp_path)))
    verify(parent, tmp_path, stamp)
    with pytest.raises(ValueError):
        verify(dict(parent, revision=14), tmp_path, stamp)
    (tmp_path / "money.duckdb").write_bytes(b"tampered")
    with pytest.raises(ValueError):
        verify(parent, tmp_path, stamp)
