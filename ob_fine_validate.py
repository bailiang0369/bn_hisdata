#!/usr/bin/env python3
"""1s 细粒度盘口数据集独立校验（Kaggle 入口，PROJECTS["obfine1sval"]）。

不挂载 dataset_sources（10.4GB 输入挂载会卡在启动阶段），改为 kernel 内按文件
下载 + 只读必要列（约 35/91 列），结果只 print 到日志，不拉大数据产物回本地。

env:
  MONTHS   逗号分隔的月份子集，如 2026-04,2026-09,2026-11；留空=全部 17 个月
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import polars as pl

HERE = Path(__file__).resolve().parent
for _p in (str(HERE), str(HERE / "orderbook"), str(HERE / "features")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

DATASET = os.environ.get("OB_FINE_DATASET", "byh850515/ob-fine-1s")
T0 = time.time()

# 核心盘口列（不依赖 sigma）：整分钟边界应逐位一致（f32 容差内）
CORE_COLS = ["ob_mid", "ob_spread_bps", "ob_q_bid", "ob_q_ask", "ob_n_bid", "ob_n_ask"]
# 派生列（同样不依赖 sigma，但除法多、近零分母放大相对误差，仅作诊断）
DERIVED_COLS = [
    "ob_obi_total", "ob_obi_near", "ob_obi_far", "ob_obi_tilt",
    "ob_wmid_bps",
    "ob_impact_bid_bps_per_btc", "ob_impact_ask_bps_per_btc", "ob_impact_imb",
    "ob_depth_conc_bid", "ob_depth_conc_ask", "ob_levels_ratio",
    "ob_qmean_bid", "ob_qmean_ask", "ob_hhi_bid", "ob_hhi_ask",
    "ob_qmax_ratio_bid", "ob_qmax_ratio_ask", "ob_qcv_bid", "ob_qcv_ask",
]
STRICT_COLS = CORE_COLS + DERIVED_COLS
CORE_TOL = {"ob_mid": (1e-6, 0.0), "ob_spread_bps": (1e-2, 0.0),
            "ob_q_bid": (1e-3, 1e-5), "ob_q_ask": (1e-3, 1e-5),
            "ob_n_bid": (1e-3, 1e-5), "ob_n_ask": (1e-3, 1e-5)}
# sigma 相关列：1m sigma=30 个 1m 收益 std，1s sigma=30m 内 1s 收益 std，口径不同只报差异
DIAG_COLS = ["ob_sigma_bps", "ob_vol_bucket"]
ALL_COLS = STRICT_COLS + DIAG_COLS
AUDIT_COLS = ["close_time", "ob_mid", "ob_missing"]


def m1_col(c: str) -> str:
    """1m ob-dataset-vol8 的 futures 块加 ob_f_ 前缀；1s 表为裸 ob_。"""
    return "ob_f_" + c[3:] if c.startswith("ob_") else c


def log(msg: str) -> None:
    print(f"[{time.time() - T0:7.1f}s] {msg}", flush=True)


def download_1s(months: list[str], dest: Path) -> dict[str, Path]:
    dest.mkdir(parents=True, exist_ok=True)
    out: dict[str, Path] = {}
    for m in months:
        name = f"ob_v8_BTCUSDT_1s_{m}.parquet"
        p = dest / name
        if not p.exists() or p.stat().st_size == 0:
            r = subprocess.run(
                ["kaggle", "datasets", "download", "-d", DATASET, "-f", name,
                 "-p", str(dest), "--unzip", "-q"],
                capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=1800)
            if r.returncode != 0 or not p.exists():
                raise SystemExit(f"下载 {name} 失败 rc={r.returncode}: "
                                 f"{((r.stdout or '') + (r.stderr or ''))[-300:]}")
        out[m] = p
        log(f"1s ready {m}: {p.stat().st_size / 1e6:.1f} MB")
    return out


def fetch_1m(months: list[str], dest: Path) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    args = [sys.executable, str(HERE / "tools" / "fetch_release.py"),
            "--tag", "ob-dataset-vol8", "--pattern", "ob_BTCUSDT_20*.parquet",
            "--dest", str(dest), "--jobs", "4"]
    log("拉取 1m ob-dataset-vol8 月度文件 ...")
    r = subprocess.run(args, capture_output=True, text=True, encoding="utf-8",
                       errors="replace", timeout=3600)
    out = ((r.stdout or "") + "\n" + (r.stderr or "")).strip()
    if r.returncode != 0:
        raise SystemExit(f"fetch_release 失败 rc={r.returncode}: {out[-800:]}")
    missing = [m for m in months if not (dest / f"ob_BTCUSDT_{m}.parquet").exists()]
    if missing:
        raise SystemExit(f"1m 月度文件缺失: {missing}")
    log("1m 月度文件就绪")


def cmp_col(j: pl.DataFrame, col: str, tol_abs: float, tol_rel: float) -> dict:
    a = pl.col(col).cast(pl.Float64)
    b = pl.col(col + "_1m").cast(pl.Float64)
    d = (a - b).abs()
    denom = pl.col(col + "_1m").cast(pl.Float64).abs().clip(lower_bound=1e-6)
    bad = ((a.is_null() != b.is_null())
           | (~a.is_null() & (d > (tol_abs + tol_rel * denom)))).fill_null(False)
    hb = pl.col("close_time") % 3_600_000 == 0   # 自包含小时文件边界
    return j.select(
        pl.len().alias("n"), bad.sum().alias("bad"),
        (bad & hb).sum().alias("bad_hour"), (bad & ~hb).sum().alias("bad_other"),
        d.max().alias("max_abs"), (d / denom).max().alias("max_rel"),
    ).to_dicts()[0]


def main() -> int:
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass
    months = [x.strip() for x in os.environ.get("MONTHS", "").split(",") if x.strip()]
    if not months:
        months = [f"{y}-{m:02d}" for y in (2025, 2026)
                  for m in range(1, 13)
                  if "2025-07" <= f"{y}-{m:02d}" <= "2026-11"]
    log(f"校验月份 {len(months)} 个: {months[0]} .. {months[-1]}")
    files = download_1s(months, Path("/tmp/ob1s"))
    fetch_1m(months, Path("/tmp/ob1m"))

    report: dict = {"months": {}, "errors": [], "warnings": []}
    prev_last_ct: int | None = None
    prev_idx = 0
    tot_bad = 0
    tot_core_pairs = 0
    tot_gap_s = 0
    tot_bounds_unaligned = 0
    tot_both_live_mid = 0
    tot_mid_mag = {"<=1tick": 0, "<=1bps": 0, "<=10bps": 0, ">10bps": 0}
    tot_core_bad_hour = 0
    tot_core_bad_other = 0

    for m in months:
        t_m = time.time()
        schema = pl.scan_parquet(files[m]).collect_schema()
        cols = list(dict.fromkeys(AUDIT_COLS + [c for c in ALL_COLS if c in schema]))
        f1s = pl.read_parquet(files[m], columns=cols)
        errs = []
        if schema["close_time"] != pl.Int64:
            errs.append(f"close_time dtype={schema['close_time']}")
        ct = f1s["close_time"]
        if not ct.is_sorted():
            errs.append("close_time not sorted")
        if ct.n_unique() != f1s.height:
            errs.append("duplicate close_time")
        diffs = ct.diff().drop_nulls().unique().to_list()
        if diffs != [1000]:
            errs.append(f"close_time diffs != [1000]: {diffs[:5]}")
        # 行时间戳只对秒对齐做硬门禁；月首/月末不对齐来自源端 R2 小时缺口，记 WARN
        if ct.min() % 1000 != 0 or ct.max() % 1000 != 0:
            errs.append(f"close_time not second-aligned: {ct.min()}..{ct.max()}")
        unaligned = (ct.min() % 60_000 != 0) or (ct.max() % 60_000 != 0)
        if unaligned:
            tot_bounds_unaligned += 1
            warn = f"month bounds unaligned (source gap): {ct.min()}..{ct.max()}"
            log(f"    WARN {warn}")
            report["warnings"].append({"month": m, "warning": warn})
        mismatch = int((f1s["ob_mid"].is_null() != (f1s["ob_missing"] == 1)).sum())
        if mismatch:
            errs.append(f"ob_mid/ob_missing mismatch rows={mismatch}")
        fcols = [c for c in cols if schema[c] in (pl.Float32, pl.Float64)]
        nf = int(sum(f1s.select([pl.col(c).is_infinite().sum() + pl.col(c).is_nan().sum()
                                 for c in fcols]).row(0)))
        if nf:
            errs.append(f"nonfinite={nf}")
        y0, m0 = (int(x) for x in m.split("-"))
        idx = y0 * 12 + m0
        bnd = "START"
        if prev_last_ct is not None:
            # 月度文件与 1m 管线一致：每月首行是上月最后一秒（close_time 重叠 1 行），
            # 全局拼接时按 close_time 去重；无重叠但严格相邻也可接受。
            first = int(ct.min())
            if prev_idx + 1 != idx:
                bnd = f"SUBSET(skip {idx - prev_idx - 1}m)"
            elif first == prev_last_ct:
                bnd = "OK(overlap=1)"
            elif first == prev_last_ct + 1000:
                bnd = "OK(contiguous)"
            else:
                gap_s = (first - prev_last_ct) // 1000 - 1
                tot_gap_s += max(gap_s, 0)
                bnd = f"GAP({gap_s}s)"
                warn = f"month gap: prev_last={prev_last_ct} first={first} gap_s={gap_s}"
                log(f"    WARN {warn}")
                report["warnings"].append({"month": m, "warning": warn})
        prev_last_ct, prev_idx = int(ct.max()), idx

        m1 = pl.read_parquet(
            Path("/tmp/ob1m") / f"ob_BTCUSDT_{m}.parquet",
            columns=["close_time", "ob_f_missing"] + [m1_col(c) for c in ALL_COLS if c in schema])
        m1 = m1.rename({m1_col(c): c for c in ALL_COLS if c in schema}
                       | {"ob_f_missing": "_m1_missing"})
        s1 = f1s.filter(pl.col("close_time") % 60_000 == 0).select(
            ["close_time", "ob_missing"] + [c for c in ALL_COLS if c in cols])
        j = s1.join(m1, on="close_time", suffix="_1m")
        core_stats = {c: cmp_col(j, c, *CORE_TOL[c])
                      for c in CORE_COLS if c in j.columns and c + "_1m" in j.columns}
        for c, st in core_stats.items():
            tot_bad += int(st["bad"])
            tot_core_bad_hour += int(st["bad_hour"])
            tot_core_bad_other += int(st["bad_other"])
            tot_core_pairs += int(st["n"])
            if st["bad"]:
                log(f"    WARN cross1m_core {c}: bad={st['bad']}/{st['n']} "
                    f"max_abs={st['max_abs']:.4g} max_rel={st['max_rel']:.4g}")
        derived_stats = {c: cmp_col(j, c, tol_abs=1e-2, tol_rel=1e-3)
                         for c in DERIVED_COLS if c in j.columns and c + "_1m" in j.columns}
        diag_stats = {c: cmp_col(j, c, tol_abs=1e-3, tol_rel=2e-4)
                      for c in DIAG_COLS if c in j.columns and c + "_1m" in j.columns}

        # 定位 ob_mid 差异是否源于缺分钟 / 盘口状态不同
        mb = j.filter(
            (pl.col("ob_mid").is_null() != pl.col("ob_mid_1m").is_null())
            | ((pl.col("ob_mid") - pl.col("ob_mid_1m")).abs() > 1e-6))
        mb_info = mb.select(
            pl.len().alias("bad"),
            ((pl.col("ob_missing") == 1) & (pl.col("_m1_missing") == 1)).sum().alias("both_miss"),
            ((pl.col("ob_missing") == 1) & (pl.col("_m1_missing") != 1)).sum().alias("only_1s_miss"),
            ((pl.col("ob_missing") != 1) & (pl.col("_m1_missing") == 1)).sum().alias("only_1m_miss"),
            ((pl.col("ob_missing") != 1) & (pl.col("_m1_missing") != 1)).sum().alias("both_live"),
        ).to_dicts()[0]
        sample = mb.filter((pl.col("ob_missing") != 1) & (pl.col("_m1_missing") != 1)).head(4).select(
            "close_time", "ob_mid", "ob_mid_1m").to_dicts()
        if os.environ.get("DIAG_HOUR") and m == os.environ["DIAG_HOUR"]:
            cc = [c for c in CORE_COLS if c in j.columns and c + "_1m" in j.columns]
            cols_d = ["close_time", "ob_missing", "_m1_missing"] + cc + [c + "_1m" for c in cc]
            badq = j.filter(
                (pl.col("close_time") % 3_600_000 == 0)
                & ((pl.col("ob_q_bid") - pl.col("ob_q_bid_1m")).abs() > 1e-3))
            log("    DIAG_HOUR bad q_bid count=" + str(badq.height)
                + " sample=" + str(badq.head(5).select(cols_d).to_dicts()))
        # 量化 both_live 的 mid 差异幅度：小差异多为精度/边界，>10bps 才是真实盘口状态分歧
        live_diff = mb.filter((pl.col("ob_missing") != 1) & (pl.col("_m1_missing") != 1)
                              & pl.col("ob_mid").is_not_null() & pl.col("ob_mid_1m").is_not_null())
        if live_diff.height:
            mag = live_diff.select(
                ((pl.col("ob_mid") - pl.col("ob_mid_1m")).abs() / pl.col("ob_mid_1m") * 1e4)
                .alias("bps")).get_column("bps")
            # 分桶互斥，便于直接看尾部占比
            b1 = int((mag <= 0.01).sum())
            b2 = int(((mag > 0.01) & (mag <= 1.0)).sum())
            b3 = int(((mag > 1.0) & (mag <= 10.0)).sum())
            b4 = int((mag > 10.0).sum())
            tot_mid_mag["<=1tick"] += b1
            tot_mid_mag["<=1bps"] += b2
            tot_mid_mag["<=10bps"] += b3
            tot_mid_mag[">10bps"] += b4
            tot_both_live_mid += live_diff.height

        log(f"{m}: audit={'OK' if not errs else 'FAIL'} bnd={bnd} "
            f"rows={f1s.height:,} missing_s={int(f1s['ob_missing'].sum()):,} "
            f"1m_missing={int(j['_m1_missing'].sum()):,} nonfinite={nf} "
            f"1m_pairs={j.height:,} core_bad={sum(s['bad'] for s in core_stats.values())} "
            f"derived_bad={sum(s['bad'] for s in derived_stats.values())} "
            f"wall={time.time() - t_m:.1f}s")
        log(f"    core: " + ", ".join(
            f"{c}={s['bad']}/{s['n']}(hb={s['bad_hour']},other={s['bad_other']},"
            f"max_abs={s['max_abs']:.4g})" for c, s in core_stats.items()))
        log(f"    mid_bad breakdown={mb_info} mag={tot_mid_mag} sample_live_diff={sample}")
        log(f"    diag(sigma/bins): " + ", ".join(
            f"{c}=bad {s['bad']}/{s['n']}" for c, s in diag_stats.items()))
        if errs:
            log(f"    ERRORS: {errs[:6]}")
            report["errors"].append({"month": m, "errors": errs})
        report["months"][m] = {
            "rows": f1s.height, "missing_seconds": int(f1s["ob_missing"].sum()),
            "1m_missing_at_boundaries": int(j["_m1_missing"].sum()),
            "nonfinite": nf, "1m_pairs": j.height,
            "core_bad": sum(s["bad"] for s in core_stats.values()),
            "derived_bad": sum(s["bad"] for s in derived_stats.values()),
            "mid_bad_breakdown": mb_info,
            "boundary": bnd,
        }
        del f1s, m1, s1, j

    log(f"SUMMARY months={len(months)} core_pairs={tot_core_pairs:,} core_bad={tot_bad} "
        f"errors={len(report['errors'])} warnings={len(report['warnings'])} "
        f"source_gap_s={tot_gap_s:,} bounds_unaligned_months={tot_bounds_unaligned} "
        f"core_bad_hour={tot_core_bad_hour:,} core_bad_other={tot_core_bad_other:,} "
        f"both_live_mid_bad={tot_both_live_mid:,} mag={tot_mid_mag}")
    Path("/kaggle/working/ob_fine_validate.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    log("DONE" if not report["errors"] else "VALIDATION FAILED")
    return 0 if not report["errors"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
