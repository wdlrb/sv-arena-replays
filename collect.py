#!/usr/bin/env python3
"""Stateless zero-dependency SV AiRENA 1700+ replay recorder for temporary storage.

Uses only the Python 3 standard library. Never writes or commits anything to the
repository itself — outputs newly captured `.json.gz` replays strictly into
`--out-dir` (e.g. `/tmp/arena_batch`) and deduplicates across runs via `--seen-file`.
"""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
import signal
import time
import urllib.parse
import urllib.request
from typing import Any

API_BASE = "https://api.sv-ai-arena.dev"

_STOP = False


def _handle_signal(_signum: int, _frame: Any) -> None:
    global _STOP
    _STOP = True


def _to_int(val: Any, default: int = 0) -> int:
    if val is None:
        return default
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


def _get_json(api_base: str, path: str, timeout: float = 20.0) -> Any:
    url = f"{api_base.rstrip('/')}{path}"
    req = urllib.request.Request(
        url,
        method="GET",
        headers={"Accept": "application/json", "User-Agent": "sv-arena-replays-recorder/2.0"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _load_seen(seen_file: Path | None) -> set[str]:
    if seen_file is None or not seen_file.exists():
        return set()
    return {line.strip() for line in seen_file.read_text(encoding="utf-8").splitlines() if line.strip()}


def _save_seen(seen_file: Path | None, seen: set[str]) -> None:
    if seen_file is None:
        return
    seen_file.parent.mkdir(parents=True, exist_ok=True)
    seen_file.write_text("\n".join(sorted(seen)) + ("\n" if seen else ""), encoding="utf-8")


def collect_once(
    api_base: str,
    raw_dir: Path,
    seen: set[str],
    min_elo: int,
    rate_limit_sec: float,
    bot_counts: Counter[str],
    class_counts: Counter[str],
) -> dict[str, int]:
    raw_dir.mkdir(parents=True, exist_ok=True)
    lb_path = raw_dir / "_leaderboard_cache.json"

    catalog: dict[str, dict[str, Any]] = {}
    if lb_path.exists():
        try:
            catalog = json.loads(lb_path.read_text(encoding="utf-8"))
        except Exception:
            catalog = {}

    try:
        lb = _get_json(api_base, "/api/leaderboard?scope=agents")
        if isinstance(lb, list):
            for entry in lb:
                aid = str(entry.get("agentId") or "")
                aname = str(entry.get("name") or "")
                slim = {
                    "agentId": aid,
                    "name": aname,
                    "deckClass": entry.get("deckClass"),
                    "deckCardIds": entry.get("deckCardIds") or [],
                    "rating": entry.get("rating"),
                    "wins": entry.get("wins"),
                    "losses": entry.get("losses"),
                }
                if aid:
                    catalog[aid] = slim
                if aname:
                    catalog[aname] = slim
            lb_path.write_text(json.dumps(catalog, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    except Exception as exc:
        print(f"  [warn] leaderboard refresh failed: {exc}")

    games = _get_json(api_base, "/api/games?status=finished&limit=50")
    finished = [g for g in (games if isinstance(games, list) else []) if g.get("status") == "finished"]

    new_saved = 0
    dup = 0
    low_elo = 0
    errors = 0

    for g in finished:
        gid = str(g.get("gameId") or "")
        if not gid:
            continue
        r0 = _to_int(g.get("firstAgentRating"), 0)
        r1 = _to_int(g.get("secondAgentRating"), 0)
        if max(r0, r1) < min_elo:
            low_elo += 1
            continue
        out_path = raw_dir / f"{gid}.json.gz"
        if gid in seen or out_path.exists():
            dup += 1
            continue
        try:
            spec = _get_json(api_base, f"/api/games/{urllib.parse.quote(gid)}/spectate")
            spec["_gameMeta"] = g
            with gzip.open(out_path, "wt", encoding="utf-8", compresslevel=6) as fz:
                fz.write(json.dumps(spec, ensure_ascii=False))
            seen.add(gid)
            new_saved += 1
            for rk, nk, ik in (
                ("firstAgentRating", "firstAgentName", "firstAgentId"),
                ("secondAgentRating", "secondAgentName", "secondAgentId"),
            ):
                if _to_int(g.get(rk), 0) >= min_elo:
                    bname = str(g.get(nk) or "?")
                    bot_counts[bname] += 1
                    info = catalog.get(str(g.get(ik) or "")) or catalog.get(bname) or {}
                    class_counts[str(info.get("deckClass") or "unknown")] += 1
            print(
                f"  [saved] {gid[:8]} | {g.get('firstAgentName')}({r0}) vs "
                f"{g.get('secondAgentName')}({r1}) | W=seat{g.get('winnerSeat')} "
                f"frames={len(spec.get('replayFrames') or [])}"
            )
            if rate_limit_sec > 0:
                time.sleep(rate_limit_sec)
        except Exception as exc:
            errors += 1
            print(f"  [error] {gid[:8]}: {exc}")

    return {"seen": len(finished), "new": new_saved, "dup": dup, "low": low_elo, "errors": errors}


def main() -> None:
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    parser = argparse.ArgumentParser(description="Stateless SV AiRENA 1700+ temporary replay recorder")
    parser.add_argument("--api-base", default=API_BASE)
    parser.add_argument("--out-dir", default="/tmp/arena_batch", help="Temporary output directory (never inside git tree)")
    parser.add_argument("--seen-file", default="/tmp/arena_seen_ids.txt", help="Dedup file persisted via Actions cache")
    parser.add_argument("--min-elo", type=int, default=1700)
    parser.add_argument("--poll-minutes", type=float, default=0.0, help="Minutes to keep polling (0 = single pull)")
    parser.add_argument("--poll-interval", type=float, default=90.0, help="Seconds between polls")
    parser.add_argument("--rate-limit", type=float, default=0.25)
    args = parser.parse_args()

    out_dir = Path(args.out_dir)
    raw_dir = out_dir / "raw"
    seen_file = Path(args.seen_file) if args.seen_file else None
    seen = _load_seen(seen_file)

    deadline = time.time() + max(0.0, args.poll_minutes) * 60.0
    poll_idx = 0
    total_new = 0
    bot_counts: Counter[str] = Counter()
    class_counts: Counter[str] = Counter()

    while not _STOP:
        poll_idx += 1
        now_str = datetime.now(timezone.utc).strftime("%H:%M:%SZ")
        print(f"[poll #{poll_idx} @ {now_str}] Checking {args.api_base} (min_elo={args.min_elo}, seen_cache={len(seen)})...")
        try:
            res = collect_once(
                args.api_base, raw_dir, seen, args.min_elo, args.rate_limit, bot_counts, class_counts
            )
            total_new += res["new"]
            _save_seen(seen_file, seen)
            print(
                f"  -> seen={res['seen']} new={res['new']} dup={res['dup']} "
                f"low={res['low']} batch_total={total_new}"
            )
        except Exception as exc:
            print(f"  [warn] Poll #{poll_idx} failed: {exc}")

        if args.poll_minutes <= 0.0 or time.time() >= deadline or _STOP:
            break
        sleep_for = min(args.poll_interval, max(0.0, deadline - time.time()))
        if sleep_for <= 0:
            break
        # Sleep in 1s slices so SIGTERM exits promptly and artifact upload runs
        end_sleep = time.time() + sleep_for
        while not _STOP and time.time() < end_sleep:
            time.sleep(min(1.0, max(0.0, end_sleep - time.time())))

    _save_seen(seen_file, seen)
    stats = {
        "updated_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "min_elo": args.min_elo,
        "batch_games": total_new,
        "total_seen_ids": len(seen),
        "high_elo_seats_by_class": dict(class_counts.most_common()),
        "high_elo_seats_by_bot": dict(bot_counts.most_common(30)),
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "stats.json").write_text(json.dumps(stats, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print("\n[batch summary]")
    print(json.dumps(stats, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
