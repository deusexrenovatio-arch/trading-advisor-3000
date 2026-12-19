"""Compare incremental publication to a frozen full copy on the same Python/DuckDB build."""

import argparse
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
from finance_build import KEYS, build, require


def attach(db, name, path):
    db.execute("ATTACH '" + path.as_posix().replace("'", "''") + "' AS " + name + " (READ_ONLY)")


def compare(full, actual):
    with duckdb.connect(config={"threads": 2, "memory_limit": "2GiB"}) as db:
        attach(db, "expected", full)
        attach(db, "actual", actual)
        for t, keys in (
            ("economics", "instrument_id,contract_id,economics_session_date,clearing_type"),
            ("inputs", "name,day"),
            ("executions", KEYS),
        ):
            filters = ["true"]
            if t == "executions":
                years = db.execute("SELECT DISTINCT year(ts) FROM expected.executions").fetchall()
                filters = [f"year(ts)={year}" for (year,) in years]
            n = db.execute(f"SELECT count(*) FROM expected.{t}").fetchone()[0]
            require(db.execute(f"SELECT count(*) FROM actual.{t}").fetchone()[0] == n, t)
            for where in filters:
                diff = db.execute(f"""WITH a AS (FROM expected.{t} WHERE {where}),
                    b AS (FROM actual.{t} WHERE {where})
                    SELECT 1 FROM a FULL JOIN b USING ({keys})
                    WHERE a IS DISTINCT FROM b LIMIT 1""").fetchone()
                require(diff is None, f"incremental mismatch in {t} for {where}")


def check(parent, full, sources, work):
    with TemporaryDirectory(dir=work) as tmp:
        for case in ("unchanged", "economics", "clock", "full"):
            prior = Path(tmp) / f"{case}-prior.duckdb"
            shutil.copyfile(full, prior)
            with duckdb.connect(str(prior)) as db:
                db.execute("SET TimeZone='UTC'")
                if case == "clock":
                    n = db.execute("""UPDATE executions SET close_at=close_at-INTERVAL '1 second'
                        WHERE ts::date='2026-12-15'""").fetchone()[0]
                    require(n > 0, case)
                if case == "economics":
                    n = db.execute("""UPDATE inputs SET digest='changed'
                        WHERE name='raw_moex_contract_securities' AND day='2026-12-15'
                        """).fetchone()[0]
                    require(n == 1, case)
                    db.execute("""UPDATE economics SET margin_required_estimate=-1
                        WHERE economics_session_date>='2026-12-14'""")
                    db.execute("""UPDATE executions SET execution_margin_required_estimate=-1
                        WHERE close_at>='2026-12-14'""")
                if case == "full":
                    db.execute("UPDATE inputs SET digest='changed'")
            dest = Path(tmp) / f"{case}.duckdb"
            try:
                result = build(parent, dest, sources, prior)
            except ValueError as exc:
                if case == "full" and "history-wide revision" in str(exc):
                    print(case, "blocked", flush=True)
                    continue
                raise
            require(case != "full", "history-wide rewrite")
            if case == "economics":
                require(result["since"] < "2026-12-15", "did not refresh earlier session")
            else:
                require(result["since"] == "9999-12-31", "unnecessary repricing")
            compare(full, dest)
            print(case, result["since"], result["rebind"], "PASS", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("parent", "full", "sources", "work"):
        parser.add_argument(name, type=Path)
    check(**vars(parser.parse_args()))
