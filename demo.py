"""
SQLite journal modes: DELETE vs WAL vs MEMORY
=============================================

Runnable demo that compares three SQLite journal modes with five experiments:

  1. Write speed       - (a) N rows in a single transaction
                         (b) M rows with a COMMIT after every row
                             (with PRAGMA synchronous = FULL and NORMAL)
  2. Concurrency       - 1 writer + K readers running at the same time;
                         reads/second, writes/second and "database is locked" errors
  3. Crash test        - the process is killed (os._exit) in the middle of a large
                         transaction; afterwards PRAGMA integrity_check, row count
                         and a checksum are verified
  4. File observation  - which helper files (-journal, -wal, -shm) exist
                         before / during / after a transaction
  5. Charts            - results are written to CSV + Markdown and plotted with matplotlib

All data is synthetic and generated inside this script (random numbers / random text).
Only the Python standard library is required, plus matplotlib for the charts.

Usage:
    python demo.py              # full run (3 repetitions, averages reported)
    python demo.py --quick      # short version for a live demo (~1 minute)
    python demo.py --only files,crash
    python demo.py --help
"""

import argparse
import csv
import multiprocessing as mp
import os
import random
import shutil
import sqlite3
import statistics
import string
import sys
import time
from pathlib import Path

MODES = ["DELETE", "WAL", "MEMORY"]
EXTRA_MODES = ["TRUNCATE", "PERSIST", "OFF"]
SEED = 42

ROOT = Path(__file__).resolve().parent
WORK = ROOT / "_work"          # temporary databases (deleted at the start of each run)
RESULTS = ROOT / "results"     # CSV, Markdown and PNG output


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #

def random_text(rng, n):
    return "".join(rng.choices(string.ascii_letters + string.digits, k=n))


def make_rows(n, seed=SEED, text_len=50):
    """Synthetic rows: (name, amount, note)."""
    rng = random.Random(seed)
    return [(random_text(rng, 12), rng.randint(1, 10_000), random_text(rng, text_len))
            for _ in range(n)]


def fresh_db(name):
    path = WORK / name
    for suffix in ("", "-journal", "-wal", "-shm"):
        p = Path(str(path) + suffix)
        if p.exists():
            p.unlink()
    return path


def connect(path, mode, synchronous="FULL", timeout=5.0):
    # isolation_level=None -> autocommit; transactions are controlled with BEGIN/COMMIT
    con = sqlite3.connect(path, timeout=timeout, isolation_level=None)
    got = con.execute(f"PRAGMA journal_mode={mode}").fetchone()[0].upper()
    if got != mode:
        raise RuntimeError(f"journal_mode={mode} requested but SQLite returned {got}")
    con.execute(f"PRAGMA synchronous={synchronous}")
    return con


def create_table(con):
    con.execute("CREATE TABLE IF NOT EXISTS items ("
                "id INTEGER PRIMARY KEY, name TEXT, amount INTEGER, note TEXT)")


def header(title):
    print("\n" + "=" * 72)
    print(title)
    print("=" * 72)


def write_csv(name, rows, fields):
    RESULTS.mkdir(exist_ok=True)
    with open(RESULTS / name, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)


def md_table(rows, fields):
    out = ["| " + " | ".join(fields) + " |", "|" + "---|" * len(fields)]
    for r in rows:
        out.append("| " + " | ".join(str(r[f]) for f in fields) + " |")
    return "\n".join(out)


def print_table(rows, fields):
    widths = {f: max(len(f), *(len(str(r[f])) for r in rows)) for f in fields}
    print("  ".join(f.ljust(widths[f]) for f in fields))
    print("  ".join("-" * widths[f] for f in fields))
    for r in rows:
        print("  ".join(str(r[f]).ljust(widths[f]) for f in fields))


# --------------------------------------------------------------------------- #
# 1. Write speed
# --------------------------------------------------------------------------- #

def bench_bulk(mode, rows):
    path = fresh_db(f"bulk_{mode}.db")
    con = connect(path, mode)
    create_table(con)
    t0 = time.perf_counter()
    con.execute("BEGIN")
    con.executemany("INSERT INTO items(name, amount, note) VALUES (?,?,?)", rows)
    con.execute("COMMIT")
    elapsed = time.perf_counter() - t0
    con.close()
    return elapsed


def bench_commit_each(mode, rows, synchronous):
    path = fresh_db(f"each_{mode}_{synchronous}.db")
    con = connect(path, mode, synchronous=synchronous)
    create_table(con)
    t0 = time.perf_counter()
    for r in rows:
        con.execute("INSERT INTO items(name, amount, note) VALUES (?,?,?)", r)  # autocommit
    elapsed = time.perf_counter() - t0
    con.close()
    return elapsed


def run_speed(cfg):
    header(f"1) WRITE SPEED  (repetitions: {cfg.runs})")
    modes = MODES + (EXTRA_MODES if cfg.extra_modes else [])
    bulk_rows = make_rows(cfg.bulk_rows)
    each_rows = make_rows(cfg.commit_rows, seed=SEED + 1)
    results = []
    for mode in modes:
        bulk = [bench_bulk(mode, bulk_rows) for _ in range(cfg.runs)]
        each_full = [bench_commit_each(mode, each_rows, "FULL") for _ in range(cfg.runs)]
        each_normal = [bench_commit_each(mode, each_rows, "NORMAL") for _ in range(cfg.runs)]
        row = {
            "mode": mode,
            "bulk_rows": cfg.bulk_rows,
            "bulk_sec": round(statistics.mean(bulk), 4),
            "bulk_rows_per_sec": round(cfg.bulk_rows / statistics.mean(bulk)),
            "commit_rows": cfg.commit_rows,
            "commit_each_full_sec": round(statistics.mean(each_full), 3),
            "commit_each_full_tps": round(cfg.commit_rows / statistics.mean(each_full)),
            "commit_each_normal_sec": round(statistics.mean(each_normal), 3),
            "commit_each_normal_tps": round(cfg.commit_rows / statistics.mean(each_normal)),
        }
        results.append(row)
        print(f"  {mode:<8} bulk {row['bulk_sec']:>7.3f}s | "
              f"commit-each FULL {row['commit_each_full_sec']:>7.3f}s "
              f"({row['commit_each_full_tps']} tx/s) | "
              f"NORMAL {row['commit_each_normal_sec']:>7.3f}s "
              f"({row['commit_each_normal_tps']} tx/s)")
    fields = list(results[0].keys())
    write_csv("speed.csv", results, fields)
    return results


# --------------------------------------------------------------------------- #
# 2. Concurrency: 1 writer + K readers
# --------------------------------------------------------------------------- #

def _writer(path, mode, start, stop, out):
    con = connect(path, mode, timeout=0)          # timeout=0 -> do not wait, count errors
    rng = random.Random(1)
    ok = locked = 0
    start.wait()
    while not stop.is_set():
        try:
            con.execute("INSERT INTO items(name, amount, note) VALUES (?,?,?)",
                        (random_text(rng, 12), rng.randint(1, 10_000), random_text(rng, 50)))
            ok += 1
        except sqlite3.OperationalError as e:
            if "locked" in str(e) or "busy" in str(e):
                locked += 1
            else:
                raise
    con.close()
    out.put(("writer", ok, locked))


def _reader(path, idx, start, stop, out):
    con = sqlite3.connect(path, timeout=0, isolation_level=None)
    rng = random.Random(100 + idx)
    ok = locked = 0
    start.wait()
    while not stop.is_set():
        lo = rng.randint(1, 10_000)
        try:
            con.execute("SELECT count(*), sum(amount) FROM items WHERE id BETWEEN ? AND ?",
                        (lo, lo + 200)).fetchone()
            ok += 1
        except sqlite3.OperationalError as e:
            if "locked" in str(e) or "busy" in str(e):
                locked += 1
            else:
                raise
    con.close()
    out.put(("reader", ok, locked))


def concurrency_once(mode, readers, duration):
    path = fresh_db(f"conc_{mode}.db")
    con = connect(path, mode)
    create_table(con)
    con.execute("BEGIN")
    con.executemany("INSERT INTO items(name, amount, note) VALUES (?,?,?)", make_rows(10_000))
    con.execute("COMMIT")
    con.close()

    start, stop, out = mp.Event(), mp.Event(), mp.Queue()
    procs = [mp.Process(target=_writer, args=(str(path), mode, start, stop, out))]
    procs += [mp.Process(target=_reader, args=(str(path), i, start, stop, out))
              for i in range(readers)]
    for p in procs:
        p.start()
    time.sleep(1.0)                 # let every process open its connection
    start.set()
    time.sleep(duration)
    stop.set()
    res = [out.get(timeout=30) for _ in procs]
    for p in procs:
        p.join()

    w = [r for r in res if r[0] == "writer"][0]
    rd = [r for r in res if r[0] == "reader"]
    return {
        "reads_per_sec": sum(r[1] for r in rd) / duration,
        "read_locked": sum(r[2] for r in rd),
        "writes_per_sec": w[1] / duration,
        "write_locked": w[2],
    }


def run_concurrency(cfg):
    header(f"2) CONCURRENCY  (1 writer + {cfg.readers} readers, {cfg.duration}s, "
           f"repetitions: {cfg.runs})")
    results = []
    for mode in MODES:
        runs = [concurrency_once(mode, cfg.readers, cfg.duration) for _ in range(cfg.runs)]
        row = {
            "mode": mode,
            "readers": cfg.readers,
            "duration_sec": cfg.duration,
            "reads_per_sec": round(statistics.mean(r["reads_per_sec"] for r in runs)),
            "read_locked_errors": round(statistics.mean(r["read_locked"] for r in runs)),
            "writes_per_sec": round(statistics.mean(r["writes_per_sec"] for r in runs)),
            "write_locked_errors": round(statistics.mean(r["write_locked"] for r in runs)),
        }
        results.append(row)
        print(f"  {mode:<8} reads/s {row['reads_per_sec']:>8} | "
              f"read 'locked' {row['read_locked_errors']:>7} | "
              f"writes/s {row['writes_per_sec']:>6} | "
              f"write 'locked' {row['write_locked_errors']:>7}")
    write_csv("concurrency.csv", results, list(results[0].keys()))
    return results


# --------------------------------------------------------------------------- #
# 3. Crash test
# --------------------------------------------------------------------------- #

CRASH_ROWS = 20_000


def _crash_child(path, mode):
    """Start a big transaction, change most pages, then die without COMMIT/ROLLBACK."""
    con = connect(path, mode)
    con.execute("PRAGMA cache_size=10")       # tiny page cache -> dirty pages spill to disk
    con.execute("BEGIN")
    con.execute("UPDATE items SET amount = amount + 1, note = upper(note)")
    con.execute("DELETE FROM items WHERE id % 7 = 0")
    rows = make_rows(CRASH_ROWS, seed=SEED + 9)
    con.executemany("INSERT INTO items(name, amount, note) VALUES (?,?,?)", rows)
    os._exit(1)                               # like kill -9: no commit, no cleanup


def crash_once(mode, trial):
    path = fresh_db(f"crash_{mode}_{trial}.db")
    con = connect(path, mode)
    create_table(con)
    con.execute("CREATE INDEX idx_amount ON items(amount)")
    con.execute("BEGIN")
    con.executemany("INSERT INTO items(name, amount, note) VALUES (?,?,?)",
                    make_rows(CRASH_ROWS, seed=SEED + trial))
    con.execute("COMMIT")
    exp_count, exp_sum = con.execute("SELECT count(*), sum(amount) FROM items").fetchone()
    con.close()

    p = mp.Process(target=_crash_child, args=(str(path), mode))
    p.start()
    p.join()

    con = sqlite3.connect(path, isolation_level=None)   # reopening triggers recovery
    try:
        integrity = con.execute("PRAGMA integrity_check").fetchall()
        integrity_ok = len(integrity) == 1 and integrity[0][0] == "ok"
        integrity_msg = "ok" if integrity_ok else integrity[0][0][:80]
    except sqlite3.DatabaseError as e:
        integrity_ok, integrity_msg = False, f"ERROR: {e}"
    try:
        count, total = con.execute("SELECT count(*), sum(amount) FROM items").fetchone()
    except sqlite3.DatabaseError as e:
        count, total = None, None
        integrity_msg += f" / SELECT failed: {e}"
    con.close()

    consistent = integrity_ok and count == exp_count and total == exp_sum
    return {
        "mode": mode, "trial": trial, "exit_code": p.exitcode,
        "integrity": integrity_msg,
        "expected_rows": exp_count, "rows_after": count,
        "expected_sum": exp_sum, "sum_after": total,
        "consistent": consistent,
    }


def run_crash(cfg):
    header(f"3) CRASH TEST  (os._exit in the middle of a transaction, trials: {cfg.crash_trials})")
    detail, summary = [], []
    for mode in MODES:
        trials = [crash_once(mode, t) for t in range(1, cfg.crash_trials + 1)]
        detail += trials
        bad_integrity = sum(1 for t in trials if t["integrity"] != "ok")
        inconsistent = sum(1 for t in trials if not t["consistent"])
        summary.append({
            "mode": mode, "trials": len(trials),
            "consistent": len(trials) - inconsistent,
            "integrity_failed": bad_integrity,
            "wrong_data": inconsistent - bad_integrity,
        })
        last = trials[-1]
        print(f"  {mode:<8} consistent {len(trials) - inconsistent}/{len(trials)} | "
              f"integrity_check failed {bad_integrity} | "
              f"example: rows {last['rows_after']} (expected {last['expected_rows']}), "
              f"integrity '{last['integrity']}'")
    write_csv("crash_detail.csv", detail, list(detail[0].keys()))
    write_csv("crash.csv", summary, list(summary[0].keys()))
    return summary


# --------------------------------------------------------------------------- #
# 4. File observation
# --------------------------------------------------------------------------- #

def list_files(path):
    base = path.name
    found = []
    for suffix in ("-journal", "-wal", "-shm"):
        p = Path(str(path) + suffix)
        if p.exists():
            found.append(f"{base}{suffix} ({p.stat().st_size // 1024} KB)")
    return ", ".join(found) if found else "(none)"


def run_files(cfg):
    header("4) FILE OBSERVATION  (helper files next to the .db file)")
    results = []
    for mode in MODES:
        path = fresh_db(f"files_{mode}.db")
        con = connect(path, mode)
        create_table(con)
        con.execute("BEGIN")
        con.executemany("INSERT INTO items(name, amount, note) VALUES (?,?,?)", make_rows(5_000))
        con.execute("COMMIT")
        before = list_files(path)

        con.execute("BEGIN")
        con.execute("UPDATE items SET amount = amount + 1")
        during = list_files(path)
        con.execute("COMMIT")
        after_commit = list_files(path)

        con.close()
        after_close = list_files(path)
        row = {"mode": mode, "connection_open": before, "during_transaction": during,
               "after_commit": after_commit, "after_close": after_close}
        results.append(row)
        print(f"  {mode}")
        for k in ("connection_open", "during_transaction", "after_commit", "after_close"):
            print(f"      {k:<20} {row[k]}")
    write_csv("files.csv", results, list(results[0].keys()))
    return results


# --------------------------------------------------------------------------- #
# 5. Charts
# --------------------------------------------------------------------------- #

# One fixed colour per mode (colour-blind safe categorical order), never re-assigned.
COLORS = {"DELETE": "#257de0", "WAL": "#f47230", "MEMORY": "#00b894"}
TEXT, TEXT2, GRID = "#191919", "#666666", "#e6e6e6"


def _style(ax, title, ylabel):
    ax.set_title(title, loc="left", fontsize=13, color=TEXT, pad=12)
    ax.set_ylabel(ylabel, color=TEXT2)
    ax.spines[["top", "right"]].set_visible(False)
    ax.spines[["left", "bottom"]].set_color(GRID)
    ax.tick_params(colors=TEXT2)
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def _bars(ax, labels, values, fmt="{:,.0f}"):
    bars = ax.bar(labels, values, width=0.55,
                  color=[COLORS.get(l, "#999999") for l in labels],
                  edgecolor="white", linewidth=2)
    top = max(values) if max(values) > 0 else 1
    for b, v in zip(bars, values):
        ax.text(b.get_x() + b.get_width() / 2, b.get_height() + top * 0.02,
                fmt.format(v), ha="center", va="bottom", color=TEXT, fontsize=10)
    ax.set_ylim(0, top * 1.15)


def make_charts(speed, conc, crash):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("\n  matplotlib is not installed -> charts skipped (pip install matplotlib)")
        return
    header("5) CHARTS")
    RESULTS.mkdir(exist_ok=True)
    made = []

    if speed:
        sp = [r for r in speed if r["mode"] in MODES]
        m = [r["mode"] for r in sp]

        fig, ax = plt.subplots(figsize=(7, 4.5))
        _bars(ax, m, [r["bulk_sec"] for r in sp], "{:.3f} s")
        _style(ax, f"(a) {sp[0]['bulk_rows']:,} rows in ONE transaction", "seconds (lower is better)")
        fig.tight_layout(); fig.savefig(RESULTS / "1a_bulk_insert.png", dpi=150); plt.close(fig)
        made.append("1a_bulk_insert.png")

        fig, ax = plt.subplots(figsize=(7, 4.5))
        _bars(ax, m, [r["commit_each_full_tps"] for r in sp], "{:,.0f}")
        _style(ax, f"(b) COMMIT after every row ({sp[0]['commit_rows']:,} rows, synchronous=FULL)",
               "transactions / second (higher is better)")
        fig.tight_layout(); fig.savefig(RESULTS / "1b_commit_each.png", dpi=150); plt.close(fig)
        made.append("1b_commit_each.png")

        # synchronous FULL vs NORMAL: grouped bars, mode keeps its colour, NORMAL is hatched
        fig, ax = plt.subplots(figsize=(7.5, 4.5))
        x = range(len(m)); w = 0.36
        full = [r["commit_each_full_tps"] for r in sp]
        normal = [r["commit_each_normal_tps"] for r in sp]
        top = max(full + normal)
        for i, mode in enumerate(m):
            for off, val, hatch in ((-w / 2, full[i], None), (w / 2, normal[i], "//")):
                ax.bar(i + off, val, width=w, color=COLORS[mode], edgecolor="white",
                       linewidth=2, hatch=hatch)
                ax.text(i + off, val + top * 0.02, f"{val:,.0f}", ha="center",
                        va="bottom", fontsize=9, color=TEXT)
        ax.set_xticks(list(x)); ax.set_xticklabels(m)
        ax.set_ylim(0, top * 1.18)
        from matplotlib.patches import Patch
        ax.legend(handles=[Patch(facecolor="#bbbbbb", edgecolor="white", label="synchronous=FULL"),
                           Patch(facecolor="#bbbbbb", edgecolor="white", hatch="//",
                                 label="synchronous=NORMAL")],
                  frameon=False, loc="upper left")
        _style(ax, "Effect of PRAGMA synchronous (COMMIT after every row)",
               "transactions / second (higher is better)")
        fig.tight_layout(); fig.savefig(RESULTS / "1c_synchronous.png", dpi=150); plt.close(fig)
        made.append("1c_synchronous.png")

    if conc:
        m = [r["mode"] for r in conc]
        fig, axes = plt.subplots(1, 2, figsize=(11, 4.5))
        _bars(axes[0], m, [r["reads_per_sec"] for r in conc])
        _style(axes[0], f"Reads / second while 1 writer is active ({conc[0]['readers']} readers)",
               "reads / second (higher is better)")
        _bars(axes[1], m, [r["read_locked_errors"] + r["write_locked_errors"] for r in conc])
        _style(axes[1], f"'database is locked' errors in {conc[0]['duration_sec']} s",
               "errors (lower is better)")
        fig.tight_layout(); fig.savefig(RESULTS / "2_concurrency.png", dpi=150); plt.close(fig)
        made.append("2_concurrency.png")

    if crash:
        m = [r["mode"] for r in crash]
        fig, ax = plt.subplots(figsize=(7, 4.5))
        ok = [r["consistent"] for r in crash]
        bad = [r["trials"] - r["consistent"] for r in crash]
        ax.bar(m, ok, width=0.55, color=[COLORS[x] for x in m], edgecolor="white", linewidth=2,
               label="consistent after crash")
        ax.bar(m, bad, bottom=ok, width=0.55, color="white", edgecolor=[COLORS[x] for x in m],
               linewidth=2, hatch="xx", label="corrupt / wrong data")
        for i, (o, b) in enumerate(zip(ok, bad)):
            ax.text(i, o + b + 0.1, f"{o}/{o + b} ok", ha="center", va="bottom", color=TEXT)
        ax.set_ylim(0, max(r["trials"] for r in crash) * 1.2)
        ax.legend(frameon=False, loc="upper left")
        _style(ax, "Crash in the middle of a transaction", "trials")
        fig.tight_layout(); fig.savefig(RESULTS / "3_crash.png", dpi=150); plt.close(fig)
        made.append("3_crash.png")

    for f in made:
        print(f"  {RESULTS.name}/{f}")


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #

def write_summary(cfg, speed, conc, crash, files):
    parts = [
        "# Results: SQLite journal modes (DELETE vs WAL vs MEMORY)\n",
        f"- SQLite {sqlite3.sqlite_version}, Python {sys.version.split()[0]}, {sys.platform}",
        f"- Repetitions per measurement: {cfg.runs} (values are averages)",
        f"- Generated by `python demo.py{' --quick' if cfg.quick else ''}` "
        f"on {time.strftime('%Y-%m-%d %H:%M')}\n",
    ]
    if speed:
        parts += ["## 1. Write speed\n",
                  md_table(speed, ["mode", "bulk_rows", "bulk_sec", "bulk_rows_per_sec"]), "",
                  md_table(speed, ["mode", "commit_rows", "commit_each_full_sec",
                                   "commit_each_full_tps", "commit_each_normal_sec",
                                   "commit_each_normal_tps"]), ""]
    if conc:
        parts += ["## 2. Concurrency\n", md_table(conc, list(conc[0].keys())), ""]
    if crash:
        parts += ["## 3. Crash test\n", md_table(crash, list(crash[0].keys())), "",
                  f"Details per trial: `{RESULTS.name}/crash_detail.csv`.", ""]
    if files:
        parts += ["## 4. Helper files\n", md_table(files, list(files[0].keys())), ""]
    (RESULTS / "summary.md").write_text("\n".join(parts), encoding="utf-8")
    print(f"\n  {RESULTS.name}/summary.md written")


def main():
    ap = argparse.ArgumentParser(description="SQLite journal modes demo (DELETE / WAL / MEMORY)")
    ap.add_argument("--quick", action="store_true", help="smaller, faster run for a live demo")
    ap.add_argument("--runs", type=int, help="repetitions per measurement (default 3, quick 1)")
    ap.add_argument("--only", default="speed,concurrency,crash,files",
                    help="comma separated subset: speed,concurrency,crash,files")
    ap.add_argument("--extra-modes", action="store_true",
                    help="also measure TRUNCATE, PERSIST and OFF in the speed test")
    cfg = ap.parse_args()

    cfg.runs = cfg.runs or (1 if cfg.quick else 3)
    cfg.bulk_rows = 20_000 if cfg.quick else 100_000
    cfg.commit_rows = 1_000 if cfg.quick else 5_000
    cfg.readers = 3
    cfg.duration = 3 if cfg.quick else 5
    cfg.crash_trials = 3 if cfg.quick else 5
    only = {s.strip() for s in cfg.only.split(",")}

    # --quick writes to its own folder so the committed full results are not overwritten
    global RESULTS
    if cfg.quick:
        RESULTS = ROOT / "results_quick"

    print(f"SQLite {sqlite3.sqlite_version} | Python {sys.version.split()[0]} | {sys.platform}")
    if WORK.exists():
        shutil.rmtree(WORK, ignore_errors=True)
    WORK.mkdir(exist_ok=True)
    RESULTS.mkdir(exist_ok=True)

    files = run_files(cfg) if "files" in only else None
    speed = run_speed(cfg) if "speed" in only else None
    conc = run_concurrency(cfg) if "concurrency" in only else None
    crash = run_crash(cfg) if "crash" in only else None
    make_charts(speed, conc, crash)
    write_summary(cfg, speed, conc, crash, files)
    print(f"\nDone. Open the {RESULTS.name}/ folder for CSV files, summary.md and the charts.")


if __name__ == "__main__":
    mp.freeze_support()
    main()
