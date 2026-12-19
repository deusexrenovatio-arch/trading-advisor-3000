"""Fence projection and retry on archived controller approval of the exact native attempt."""

import re
from dataclasses import asdict
from pathlib import Path
from uuid import UUID

from pricing import read, require, token

BOOT = (
    13,
    "1248ff2ecd20ba3803f7c053b1b6b7c728a07b56b25e80b67f875564b5603ea3",
    "0be412d1677842ccd713d324bfac7f04262a0740765ab4a36df3e10b9c4f6b86",
)
MODE = "dual-sha256-v1"
JOB = "resident_pair_job.py-"
PHASES = [
    JOB + "scheduled-data",
    JOB + "scheduled-cf",
    "cf_stage.py-night",
    JOB + "scheduled-research",
    JOB + "scheduled-research",
    JOB + "read",
]
REVALIDATION = [
    "revalidate.py-" + phase for phase in ("admission", "data", "cf", "research", "patch")
] + [PHASES[-1]]
STOP = "unconfirmed guarded night, operator reconciliation required"


def _approval(work, expected, old_binding, new_binding, output, tables):
    folder = work / "proofs"
    require(folder.is_dir() and not folder.is_symlink(), STOP)
    proofs = []
    for path in folder.glob("*/guard.json"):
        require(not path.parent.is_symlink(), STOP)
        proof = read(path)
        if proof.get("accepted") is True and proof.get("expected") == expected:
            proofs.append(proof)
    require(len(proofs) == 1, STOP)
    p = proofs[0]
    h, size, sha = p["host"], expected["size"], expected["sha256"]
    events = p["publication"]
    require(
        [e["event"] for e in events]
        == [
            "reader_parent",
            "native_parent",
            "handoff",
            "writer_parent",
            "writer_output",
            "reader_output",
            "native_output",
        ]
        and all(e["session"] == h["session"] for e in events)
        and events[0]["sha256"] == events[3]["sha256"] == sha
        and events[1]["binding"] == old_binding
        and events[4]["sha256"] == events[5]["sha256"] == output
        and events[6]["binding"] == new_binding
        and events[6]["routes"] == sorted(tables),
        STOP,
    )
    n, guest, calls = len(PHASES), h["guest_checks"], h["checks"]
    handoff = dict(
        stage="commit_duckdb_publication.before_write",
        writer_authorized=False,
        requires_fenced_rehash=True,
    )
    require(
        p["policy"] == h["mode"] == MODE
        and h["generation"] == expected["head"]
        and h["attempt"] == expected["attempt"]
        and h["revision"] == expected["revision"]
        and h["size"] == size
        and h["sha256"] == sha
        and re.fullmatch("[0-9a-f]{64}", h["session"])
        and h["failed"] is None
        and h["handoff"] is True
        and token(h["handoff_record"]) == token(handoff)
        and h["active"] is h["ntfs_reserve_held"] is h["sha_reuse_allowed"] is False
        and h["guest_confirmation_pending"] is False
        and p["expected_remote_checks"]
        == h["remote_checks"]
        == h["guest_full_checks"]
        == len(guest)
        == n
        and h["full_checks"] == n + 1
        and h["full_bytes"] == size * (n + 1)
        and h["guest_full_bytes"] == size * n
        and len({c["nonce"] for c in guest}) == n
        and [c["stage"] for c in calls] in (["admission", *PHASES], ["admission", *REVALIDATION])
        and all(c["bytes"] == size and c["sha256"] == sha for c in calls + guest)
        and all(
            c["session"] == h["session"]
            and c["number"] == i
            and c["mode"] == MODE
            and c["eof"] is True
            and c["stage"] == calls[i]["stage"]
            and c["buffer_bytes"] == 2**21
            for i, c in enumerate(guest, 1)
        ),
        STOP,
    )


def guard_proof(root: Path, work: Path, selection, head: str, m: dict, document: dict):
    try:
        rev, binding = selection.revision, selection.binding_sha256
        prior, compact, day = m["previous"], m["compact"], m["session"]
        src, rows = compact["source"], m["rows"]
        require(
            token(m) == head and all(re.fullmatch("[0-9a-f]{64}", k) for k in (prior, src)), STOP
        )
        path = root / "accepted" / head
        proof = read(path / "native-consumer.json")
        pub = dict(id=head, source=src, parent=prior, session=day, binding=binding)
        require(
            read(path / "published.json") == pub
            and read(path / "selected.json") == asdict(selection)
            and proof["snapshot"] == document["research"]["snapshot_id"] == head
            and document["data"]["snapshot_id"] == m["data"]
            and m["db"] == "market.duckdb"
            and document["catalogs"]["market_current"]["sha256"] == m["db_sha256"]
            and proof["source"] == src
            and proof["signature"] == compact["signature"] == token(proof["tables"])
            and len(document["tables"]) == len(rows) == 34
            and {Path(k).stem for k in document["tables"]} == set(rows)
            and {k: v["rows"] for k, v in proof["tables"].items()} == rows
            and len(m["checks"]) == 8
            and set(m["checks"].values()) == {"pass"},
            STOP,
        )
        if (rev, head, binding) == BOOT:
            return
        before = read(root / "generations" / (prior + ".json"))
        origin = read(root / "generations" / (src + ".json"))
        old = read(root / "accepted" / prior / "selected.json")
        file = read(root / "accepted" / prior / "physical.json")
        plan = dict(
            selection=old, head=prior, before=before["compact"], target=compact, reverse=False
        )
        op = origin["operation"]
        attempt = str(UUID(op["intent"]["chain"]["attempt"]))
        chain = dict(attempt=attempt, parent=prior, day=day, input=m["input_id"])
        require(
            rev > BOOT[0]
            and old["revision"] == rev - 1
            and old["engine"] == selection.engine == "duckdb"
            and token(before) == prior
            and token(origin) == src
            and token(op) == origin["operation_token"]
            and m["action"] == dict(kind="night", intent=token(plan))
            and op["intent"]["chain"] == chain
            and all(
                origin[k] == m[k]
                for k in ("previous", "session", "input_id", "data", "rows", "checks")
            )
            and before["db_sha256"] == file["sha256"]
            and file["bytes"] > 0,
            STOP,
        )
        _approval(
            work,
            dict(
                head=prior,
                revision=rev - 1,
                sha256=file["sha256"],
                size=file["bytes"],
                attempt=attempt,
                day=day,
            ),
            old["binding_sha256"],
            binding,
            m["db_sha256"],
            document["tables"],
        )
    except (OSError, KeyError, TypeError, ValueError, AttributeError) as exc:
        raise ValueError(STOP) from exc
