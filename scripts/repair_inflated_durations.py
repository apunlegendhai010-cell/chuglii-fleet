#!/usr/bin/env python3
"""
repair_inflated_durations.py — one-off DB repair for recordings whose stored
duration is inflated ~2-3x by container timestamps that ran faster than real
time (root cause fixed in commit 9afab01: some source streams carry PTS
advancing ~2x wall clock, so ffprobe metadata overstated the media span while
the byte count held exactly one rotation window at the stream's normal rate).

The inflation IS the metadata, so no probe of the original can recover the
truth. The repair uses the fleet's own data instead:

  baseline(username) = median bitrate (filesize*8/duration) over that
                       username's own single-window recordings (300s..4300s),
                       which are honest (verified: per-model bitrate is stable
                       across a model's recordings).
  est_real           = filesize * 8 / baseline
  patch              = only when est_real lands within +-12% of an exact
                       inflation multiple of the claimed span (claimed/2 or
                       claimed/3), i.e. the row has the measured doubling
                       signature. PATCH is conditional (duration eq the
                       claimed value) so a concurrent fleet writer is never
                       stomped.

Rows without a same-username baseline are reported, not patched (run with
--fleet-fallback to allow the fleet-wide median for those, gated the same
way).

Usage:
    python repair_inflated_durations.py [--apply] [--limit N]
        [--min-duration S] [--window S] [--fleet-fallback]

Env: SUPABASE_URL + SUPABASE_API_KEY (service role) from .env / remote.env /
environment, curl transport (the zone challenges non-curl user agents).
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import sys
import urllib.parse


def load_env(path: str = ".env") -> dict:
    env = {}
    try:
        with open(path, "r", encoding="utf-8") as fh:
            for raw in fh:
                line = raw.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, _, val = line.partition("=")
                env[key.strip()] = val.strip().strip('"').strip("'")
    except FileNotFoundError:
        pass
    # remote.env (gitignored) carries the real service-role key; .env only has
    # the anon key, which RLS silently no-ops on writes.
    for alt in ("remote.env", "../chuglii-supabase/remote.env"):
        try:
            with open(alt, "r", encoding="utf-8") as fh:
                for raw in fh:
                    line = raw.strip()
                    if not line or line.startswith("#") or "=" not in line:
                        continue
                    k, _, v = line.partition("=")
                    if k.strip() == "REMOTE_URL" and "supabase" in v:
                        env.setdefault("SUPABASE_URL", v.strip().strip('"').strip("'"))
                    if k.strip() == "REMOTE_SERVICE_KEY":
                        env.setdefault("SUPABASE_API_KEY", v.strip().strip('"').strip("'"))
        except FileNotFoundError:
            pass
    for key in ("SUPABASE_URL", "SUPABASE_API_KEY"):
        if os.environ.get(key):
            env[key] = os.environ[key]
    if not env.get("SUPABASE_URL") or not env.get("SUPABASE_API_KEY"):
        sys.exit("SUPABASE_URL / SUPABASE_API_KEY not found (env or .env)")
    return env


def sb(env: dict, table: str, query: str):
    url = f"{env['SUPABASE_URL'].rstrip('/')}/rest/v1/{table}?{query}"
    out = subprocess.run(
        ["curl", "-s", "--max-time", "30", url,
         "-H", f"apikey: {env['SUPABASE_API_KEY']}",
         "-H", f"Authorization: Bearer {env['SUPABASE_API_KEY']}"],
        capture_output=True, text=True, timeout=40,
    ).stdout
    try:
        return json.loads(out)
    except json.JSONDecodeError:
        return {"error": out[:200]}


def sb_patch_conditional(env: dict, table: str, match: dict, updates: dict,
                         tol_fields: tuple[str, ...] = ("duration",),
                         tol_abs: float = 2.0) -> tuple[bool, str]:
    """PATCH only when every matched column still holds its expected value.
    Float columns use a +/-tol_abs range filter: float8 equality via query
    params silently matches zero rows (204) when the stored value has more
    precision than the literal."""
    base = env["SUPABASE_URL"].rstrip("/")
    parts = []
    for k, v in match.items():
        if k in tol_fields:
            lo = urllib.parse.quote(str(float(v) - tol_abs), safe="")
            hi = urllib.parse.quote(str(float(v) + tol_abs), safe="")
            parts.append(f"{k}=gte.{lo}&{k}=lte.{hi}")
        else:
            parts.append(f"{k}=eq.{urllib.parse.quote(str(v), safe='')}")
    cond = "&".join(parts)
    r = subprocess.run(
        ["curl", "-s", "-w", "\n%{http_code}", "--max-time", "30",
         "-X", "PATCH", f"{base}/rest/v1/{table}?{cond}",
         "-H", f"apikey: {env['SUPABASE_API_KEY']}",
         "-H", f"Authorization: Bearer {env['SUPABASE_API_KEY']}",
         "-H", "Content-Type: application/json",
         "-H", "Prefer: return=representation",
         "-d", json.dumps(updates)],
        capture_output=True, text=True, timeout=40,
    )
    body, _, code = r.stdout.strip().rpartition("\n")
    if code.strip() != "200":
        return False, code.strip()
    try:
        return len(json.loads(body)) > 0, code.strip()
    except json.JSONDecodeError:
        return False, body[:120]


def bitrate_bps(row: dict) -> float | None:
    d, f = row.get("duration") or 0, row.get("filesize") or 0
    if d > 0 and f > 0:
        return f * 8.0 / d
    return None


def near(value: float, target: float, tol: float = 0.12) -> bool:
    return target > 0 and abs(value - target) <= target * tol


def inflation_estimate(claimed: float, est_real: float) -> float | None:
    """Return est_real if it matches the doubling/tripling signature."""
    for k in (2.0, 3.0):
        if near(est_real, claimed / k):
            return claimed / k
    return None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true", help="actually PATCH (default: report only)")
    ap.add_argument("--limit", type=int, default=50, help="max candidate rows")
    ap.add_argument("--min-duration", type=float, default=6600.0,
                    help="only rows claiming at least this many seconds")
    ap.add_argument("--baseline-window", type=float, default=4300.0,
                    help="baseline rows must claim at most this many seconds")
    ap.add_argument("--fleet-fallback", action="store_true",
                    help="allow the fleet-wide median bitrate when a username has no baseline")
    args = ap.parse_args()

    env = load_env()

    # Fleet-wide honest-bitrate baseline over single-window rows.
    fleet = sb(env, "recordings",
               f"select=filename,username,duration,filesize"
               f"&duration=gte.300&duration=lte.{args.baseline_window}"
               f"&order=timestamp.desc&limit=300")
    if not isinstance(fleet, list):
        print("baseline query failed:", fleet)
        return 1
    fleet_bps = sorted(b for row in fleet if (b := bitrate_bps(row)))
    fleet_median = statistics.median(fleet_bps) if fleet_bps else None
    print(f"fleet baseline: {len(fleet_bps)} single-window rows, "
          f"median {fleet_median/1e6:.2f} Mbps" if fleet_median else "no fleet baseline")

    rows = sb(env, "recordings",
              f"select=id,username,filename,duration,filesize,timestamp"
              f"&duration=gte.{args.min_duration}"
              f"&order=timestamp.desc&limit={args.limit}")
    if not isinstance(rows, list):
        print("candidate query failed:", rows)
        return 1
    print(f"candidates claiming >= {args.min_duration:.0f}s: {len(rows)}\n")

    patched = honest = skipped = 0
    by_user: dict[str, list[float]] = {}
    for row in fleet:
        if (b := bitrate_bps(row)):
            by_user.setdefault(row["username"], []).append(b)

    for row in rows:
        fn = row["filename"][:52]
        claimed = float(row.get("duration") or 0)
        size = row.get("filesize") or 0
        if not size:
            print(f"  [skip] {fn:52} no filesize")
            skipped += 1
            continue

        base = by_user.get(row["username"], [])
        source = "user"
        if base:
            bps = statistics.median(base)
        elif args.fleet_fallback and fleet_median:
            bps, source = fleet_median, "fleet"
        else:
            print(f"  [skip] {fn:52} no {row['username']} baseline (claimed={claimed:.0f}s)")
            skipped += 1
            continue

        est_real = size * 8.0 / bps
        real = inflation_estimate(claimed, est_real)
        if real is None:
            print(f"  [ok  ] {fn:52} claimed={claimed:7.0f}s est={est_real:7.0f}s ({source}) — no doubling signature")
            honest += 1
            continue

        new_dur = round(real, 3)
        action = "PATCH" if args.apply else "WOULD PATCH"
        print(f"  [{action}] {fn:52} claimed={claimed:7.0f}s -> {new_dur:7.0f}s "
              f"(est from {source} baseline {bps/1e6:.2f} Mbps)")
        if args.apply:
            ok, code = sb_patch_conditional(env, "recordings",
                                            {"id": row["id"], "duration": claimed},
                                            {"duration": new_dur})
            if ok:
                patched += 1
            else:
                print(f"         conditional PATCH failed (HTTP {code}) — row changed concurrently?")
                skipped += 1

    mode = "" if args.apply else "  (report only — pass --apply to write)"
    print(f"\ndone: patched={patched} honest={honest} skipped={skipped}{mode}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
