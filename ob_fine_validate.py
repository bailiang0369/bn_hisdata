#!/usr/bin/env python3
"""1s 细粒度盘口数据集的独立校验（Kaggle 入口，PROJECTS["obfine1sval"]）。

数据源：
  * /kaggle/input/ob-fine-1s 下的 17 个 ob_v8_BTCUSDT_1s_{YYYY-MM}.parquet
    （由 launcher 的 dataset_sources 挂载，无需重复下载）
  * GitHub Release ob-dataset-vol8 的同月 1m 特征 ob_BTCUSDT_{YYYY-MM}.parquet

校验项（只 print 结论到日志，不拉大数据产物回本地）：
  1. audit_feat：单调/去重/连续 1s 网格/91 列/ob_mid 与 ob_missing 一致；
  2. 非有限值（inf/NaN）计数必须为 0；
  3. 跨月边界 close_time 严格衔接（上月 last + 1000 == 下月 first）；
  4. 整分钟边界 cross-check：1s 表 close_time%60000==0 的行，与 1m 表同
     close_time 的行逐列比对（sigma 无关列严格门禁，sigma 相关列仅诊断）；
  5. 缺秒 / null 按月汇总。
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

from ob_fine_run import audit_feat  # noqa: E402

T0 = time.time()

# 不依赖 sigma 的 L1 截面列：1s 与 1m 共享同一公式，整分钟边界应逐位一致（f32 容差内）
STRICT_COLS = [
    "ob_mid", "ob_spread_bps",
    "ob_q_bid", "ob_q_ask", "ob_n_bid", "ob_n_ask",
    "ob_obi_total", "ob_obi_near", "ob_obi_far", "ob_obi_tilt",
    "ob_wmid_bps",
    "ob_impact_bid_bps_per_btc", "ob_impact_ask_bps_per_btc", "ob_impact_imb",
    "ob_depth_conc_bid", "ob_depth_conc_ask", "ob_levels_ratio",
    "ob_qmean_bid", "ob_qmean_ask", "ob_hhi_bid", "ob_hhi_ask",
    "ob_qmax_ratio_bid", "ob_qmax_ratio_ask", "ob_qcv_bid", "ob_qcv_ask",
]
# sigma 相关列：1m sigma=30 个 1m 收益 std，1s sigma=30m 内 1s 收益 std，口径不同只报差异
DIAG_COLS = ["ob_sigma_bps", "ob_q_bid_b0", "ob_q_ask_b0", "ob_vol_bucket"]
ALL_COLS = STRICT_COLS + DIAG_COLS


def log(msg: str) -> None:
    print(f"[{time.time() - T0:7.1f}s] {msg}", flush=True)


def find_1s_files() -> dict[str, Path]:
    roots = [Path("/kaggle/input/ob-fine-1s")]
    roots += sorted(Path("/kaggle/input").glob("*/ob_v8_BTCUSDT_1s_*.parquet"))
    found: dict[str, Path] = {}
    for r in roots:
        if r.is_file():
            m = r.stem.rsplit("_", 1)[-1]
            found[m] = r
        elif r.is_dir():
            for p in r.glob("ob_v8_BTCUSDT_1s_*.parquet"):
                found[p.stem.rsplit("_", 1)[-1]] = p
    return dict(sorted(found.items()))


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


def nonfinite_count(df: pl.DataFrame) -> int:
    fcols = [c for c in df.columns if df.schema[c] in (pl.Float32, pl.Float64)]
    if not fcols:
        return 0
    exprs = [pl.col(c).is_infinite().sum().alias(c) for c in fcols]
    exprs += [pl.col(c).is_nan().sum().alias(c + "_nan") for c in fcols]
    return int(sum(df.select(exprs).row(0)))


def cmp_col(j: pl.DataFrame, col: str, tol_abs: float, tol_rel: float) -> dict:
    a = pl.col(col).cast(pl.Float64)
    b = pl.col(col + "_1m").cast(pl.Float64)
    d = (a - b).abs()
    denom = pl.col(col + "_1m").cast(pl.Float64).abs().max(1e-6)
    bad = ((a.is_null() != b.is_null())
           | (~a.is_null() & (d > (tol_abs + tol_rel * denom)))).fill_null(False)
    return j.select(
        pl.len().alias("n"), bad.sum().alias("bad"),
        d.max().alias("max_abs"), (d / denom).max().alias("max_rel"),
    ).to_dicts()[0]


def main() -> int:
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass
    files = find_1s_files()
    if not files:
        raise SystemExit("找不到 /kaggle/input/ob-fine-1s 的 1s parquet")
    months = list(files)
    log(f"1s 月度文件 {len(months)} 个: {months[0]} .. {months[-1]}")
    m1_dir = Path("/tmp/ob1m")
    fetch_1m(months, m1_dir)

    report: dict = {"months": {}, "errors": []}
    prev_last_ct: int | None = None
    tot_bad = 0
    tot_strict_pairs = 0

    for m in months:
        f1s = pl.read_parquet(files[m])
        errs, info = audit_feat(f1s)
        nf = nonfinite_count(f1s)
        if nf:
            errs.append(f"nonfinite={nf}")
        bnd = ""
        if prev_last_ct is not None:
            if info["first_close_time"] != prev_last_ct + 1000:
                errs.append(f"month gap: prev_last={prev_last_ct} first={info['first_close_time']}")
                bnd = "GAP"
            else:
                bnd = "OK"
        prev_last_ct = info["last_close_time"]

        # 整分钟边界交叉比对
        m1_cols = [c for c in ALL_COLS if c in pl.scan_parquet(m1_dir / f"ob_BTCUSDT_{m}.parquet").collect_schema()]
        m1 = pl.read_parquet(m1_dir / f"ob_BTCUSDT_{m}.parquet",
                             columns=["close_time"] + m1_cols)
        s1 = (f1s.filter(pl.col("close_time") % 60_000 == 0)
              .select(["close_time"] + [c for c in STRICT_COLS if c in f1s.columns]))
        j = s1.join(m1, on="close_time", suffix="_1m")
        strict_stats = {}
        for c in STRICT_COLS:
            if c not in j.columns or c + "_1m" not in j.columns:
                continue
            st = cmp_col(j, c, tol_abs=1e-3, tol_rel=2e-4)
            strict_stats[c] = st
            tot_bad += int(st["bad"])
            tot_strict_pairs += int(st["n"])
            if st["bad"]:
                errs.append(f"cross1m {c}: bad={st['bad']}/{st['n']} "
                            f"max_abs={st['max_abs']:.4g} max_rel={st['max_rel']:.4g}")
        diag_stats = {}
        for c in DIAG_COLS:
            if c in j.columns and c + "_1m" in j.columns:
                diag_stats[c] = cmp_col(j, c, tol_abs=1e-3, tol_rel=2e-4)

        worst = sorted(strict_stats.items(), key=lambda kv: -kv[1]["max_rel"])[:4]
        log(f"{m}: audit={'OK' if not errs else 'FAIL'} bnd={bnd} "
            f"rows={info['rows']:,} missing_s={info['missing_seconds']:,} "
            f"nonfinite={nf} null_cols={info['null_cols']} "
            f"1m_pairs={j.height:,} strict_bad={sum(s['bad'] for s in strict_stats.values())}")
        log(f"    max_rel top4: "
            + ", ".join(f"{c}={s['max_rel']:.3g}/{s['max_abs']:.3g}" for c, s in worst))
        log(f"    diag(sigma/bins): "
            + ", ".join(f"{c}=bad {s['bad']}/{s['n']} med_rel~{s['max_rel']:.3g}"
                        for c, s in diag_stats.items()))
        if errs:
            log(f"    ERRORS: {errs[:6]}")
            report["errors"].append({"month": m, "errors": errs})
        report["months"][m] = {
            "rows": info["rows"], "missing_seconds": info["missing_seconds"],
            "nonfinite": nf, "null_cols": info["null_cols"],
            "1m_pairs": j.height,
            "strict_bad": sum(s["bad"] for s in strict_stats.values()),
            "worst_rel": {c: s["max_rel"] for c, s in worst},
        }
        del f1s, m1, s1, j

    log(f"SUMMARY months={len(months)} total_strict_pairs={tot_strict_pairs:,} "
        f"total_bad={tot_bad} errors={len(report['errors'])}")
    Path("/kaggle/working/ob_fine_validate.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    log("DONE" if not report["errors"] else "VALIDATION FAILED")
    return 0 if not report["errors"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
