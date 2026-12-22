import hashlib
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
        "old",
        "final",
        "other",
        "routes",
        "backing",
        "alias",
        "tampered",
        "prior",
        "duplicate",
    ],
)
def test_guard(tmp_path, fault):
    def put(path, obj):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(obj))

    def gen(m):
        put(tmp_path / "generations" / (token(m) + ".json"), m)
        return token(m)

    rows = {str(i): i for i in range(34)}
    routes = {k + ".delta": "data" if i < 17 else "research" for k, i in rows.items()}

    def register(key, manifest, backing=None, *, corrupt=False):
        data = dict(snapshot_id=manifest["data"], manifest_sha256=manifest["data"])
        doc = dict(
            engine="duckdb",
            schema="market_read_binding.v1",
            tables=routes,
            data=data,
            research_data_parent=data,
            research=dict(snapshot_id=key, manifest_sha256=key),
            catalog_owners=dict(data="market_current", research="market_current"),
            catalogs=dict(
                backing or {},
                market_current=dict(
                    path="generations/" + manifest["db"], sha256=manifest["db_sha256"]
                ),
            ),
        )
        raw = json.dumps(doc, sort_keys=True, separators=(",", ":")).encode() + b"\n"
        pin = hashlib.sha256(raw).hexdigest()
        folder = tmp_path / "bindings"
        folder.mkdir(exist_ok=True)
        (folder / (pin + ".json")).write_bytes(raw + (b" " if corrupt else b""))
        return pin, doc

    before, day, attempt, sha = (
        dict(compact={}, db="market.duckdb", data="a" * 64, db_sha256="b" * 64),
        "2026-12-21",
        str(uuid4()),
        "b" * 64,
    )
    prior = gen(before)
    old_pin, _ = register(prior, before, corrupt=fault == "prior")
    old = dict(revision=13, engine="duckdb", binding_sha256=old_pin)
    put(tmp_path / "accepted" / prior / "selected.json", old)
    put(tmp_path / "accepted" / prior / "physical.json", dict(bytes=1, sha256=sha))
    op = dict(intent=dict(chain=dict(attempt=attempt, parent=prior, day=day, input="packet")))
    base = dict(
        previous=prior,
        session=day,
        input_id="packet",
        data="1" * 64,
        rows=rows,
        checks={str(i): "pass" for i in range(8)},
    )
    alias = "ancestor_" + prior[:14] if fault != "alias" else "ancestor_wrong"
    parent_sha = "c" * 64 if fault == "backing" else sha
    origin = dict(
        base,
        operation=op,
        operation_token=token(op),
        db="generation-v2-" + token(op) + ".duckdb",
        db_sha256="2" * 64,
        catalogs={alias: before["db"]},
        catalog_sha256={before["db"]: parent_sha},
    )
    src = gen(origin)
    candidate, _ = register(
        src,
        origin,
        {alias: dict(path="generations/market.duckdb", sha256=parent_sha)},
        corrupt=fault == "tampered",
    )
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
    head = gen(m)
    pin, doc = register(head, m)
    selected = dict(old, revision=14, binding_sha256=pin)
    folder = tmp_path / "accepted" / head
    put(folder / "selected.json", selected)
    put(
        folder / "published.json",
        dict(id=head, source=src, parent=prior, session=day, binding=pin),
    )
    put(
        folder / "native-consumer.json",
        dict(compact, tables=tables, snapshot=prior if fault == "consumer" else head),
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
                    dict(
                        event="native_parent",
                        session=sha,
                        binding={"old": old_pin, "final": pin, "other": sha}.get(fault, candidate),
                        routes=[] if fault == "routes" else sorted(routes),
                    ),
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
                        routes=sorted(routes),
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
    if fault == "duplicate":
        put(
            tmp_path / "proofs/copy/guard.json",
            json.loads((tmp_path / "proofs/archive/guard.json").read_text()),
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


@pytest.mark.parametrize("fault", ["ok", "model", "archive", "receipt", "db", "other", "next"])
def test_upgrade_only_reuses_verified_bootstrap_input(tmp_path, monkeypatch, fault):
    import guard_proof as guard
    from pricing import digest, encode, receipt, verify

    def stamp(p):
        return p.stat().st_size, p.stat().st_mtime_ns

    files = dict(guard.BOOT_COMMANDS, model="v1", archive="v1")
    manifest = dict(files=files)
    original = token(manifest)
    monkeypatch.setattr(guard, "BOOT_APP", original)
    files.update(dict.fromkeys(guard.BOOT_COMMANDS, "patched"))
    if fault in ("model", "archive"):
        files[fault] = "changed"
    (tmp_path / "manifest.json").write_bytes(encode(manifest))
    rev, head, binding = guard.BOOT
    parent = dict(revision=rev, research=head, binding_sha256=binding, app_sha256=token(manifest))
    folder = tmp_path / binding
    folder.mkdir()
    for name in ("checks.json", "money.duckdb"):
        (folder / name).write_bytes(b"approved")
    path = folder / "receipt.json"
    path.write_bytes(encode(receipt(dict(parent, app_sha256=original), folder)))
    monkeypatch.setattr(guard, "BOOT_RECEIPT", digest(path))
    if fault == "receipt":
        path.write_bytes(path.read_bytes() + b" ")
    if fault == "db":
        (folder / "money.duckdb").write_bytes(b"changed")
    if fault == "other":
        parent["binding_sha256"] = "0" * 64
    if fault == "next":
        parent["revision"] += 1
    if fault == "ok":
        assert guard.predecessor(parent, folder, tmp_path, stamp) == folder / "money.duckdb"
        with pytest.raises(ValueError):
            verify(parent, folder, stamp)  # public reads never accept the older release
    else:
        with pytest.raises(ValueError):
            guard.predecessor(parent, folder, tmp_path, stamp)
