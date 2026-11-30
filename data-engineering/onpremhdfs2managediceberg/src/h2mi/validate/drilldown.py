"""Mismatch drill-down (VAL-02, §8.8): localize an L2 mismatch to buckets, then to rows.

    1. GROUP BY pmod(row_hash, 4096) on both sides over the same scope (sync.hash_diff digests: only 4096 digests cross)
    2. the mismatching buckets -> (row_hash, count) on both sides for those buckets only
    3. the hashes whose multiplicity differs; for keyed tables the keys of those rows on each side
    4. a bounded sample (JSON) for validation_events.sample: `side`, `row_hash`, counts, keys
"""
from __future__ import annotations

import json
from dataclasses import dataclass

from ..scanner.typemap import quote
from ..sync import hash_diff as hd
from ..validate.canonical import row_hash_sql


@dataclass
class Drill:
    buckets_mismatched: list[int]
    changed: dict[int, tuple[int, int]]             # hash -> (target count, source count)
    sample: list[dict]

    def sample_json(self) -> str:
        return json.dumps(self.sample, default=str, sort_keys=True)


def _keys_sql(fq: str, columns: list[tuple[str, str]], keys: list[str], scope: str | None, hashes: list[int],
              at: str | None = None) -> str:
    h = row_hash_sql([(f"t.{quote(c)}", t) for c, t in columns])
    k = ", ".join(f"t.{quote(x)}" for x in keys)
    ids = ", ".join(str(int(x)) for x in hashes)
    where = (f"({scope}) AND " if scope else "") + f"{h} IN ({ids})"
    return f"SELECT {h} AS h, {k} FROM {fq}{' ' + at if at else ''} t WHERE {where}"


def drill(spark, source_view: str, target_fq: str, columns: list[tuple[str, str]], target_runner, *,
          source_scope: str | None, target_scope: str | None, keys: list[str] = (), sample: int = 20,
          buckets: int = hd.BUCKETS, target_at: str | None = None) -> Drill:
    """Scopes are predicates on alias `t` (the same ones the L2 used); `target_at` pins the target version the L2
    looked at (`VERSION AS OF n`)."""
    src = hd._digests(r for r in spark.sql(hd.digest_sql(source_view, columns, source_scope, buckets)).collect())
    tgt = hd._digests(target_runner.execute(hd.digest_sql(target_fq, columns, target_scope, buckets, target_at)))
    bad = hd.mismatched(src, tgt)
    if not bad:
        return Drill([], {}, [])
    probe = bad[:max(1, sample)]
    s_counts = {int(r[0]): int(r[1]) for r in spark.sql(hd.hashes_sql(source_view, columns, source_scope, probe,
                                                                         buckets)).collect()}
    t_counts = {int(r[0]): int(r[1]) for r in target_runner.execute(hd.hashes_sql(target_fq, columns, target_scope,
                                                                                    probe, buckets, target_at))}
    changed = hd.changed_hashes(s_counts, t_counts)
    picked = sorted(changed)[:sample]
    rows = [{"row_hash": h, "target_count": changed[h][0], "source_count": changed[h][1]} for h in picked]
    if keys and picked:
        sk = {int(r[0]): list(r)[1:] for r in spark.sql(_keys_sql(source_view, columns, list(keys), source_scope,
                                                                    picked)).collect()}
        tk = {int(r[0]): list(r)[1:] for r in target_runner.execute(_keys_sql(target_fq, columns, list(keys),
                                                                                target_scope, picked, target_at))}
        for r in rows:
            r["source_keys"], r["target_keys"] = sk.get(r["row_hash"]), tk.get(r["row_hash"])
    return Drill(bad, changed, rows)
