#!/usr/bin/env python3
"""1s 盘口数据集轻量补丁（不重算 R2）：按 1m ob-dataset-vol8 补正整分钟/整小时边界行。

背景：R2 每小时文件在整点前约 100ms 带一条限深初始快照，落在上一小时最后一秒的桶里；
月度 unique(close_time, keep="last") 用这条快照覆盖了上一小时末尾的真实盘口，使约
715/720 个整小时边界行的深度/档数严重偏小。仅边界行受影响（~0.027% 总行数），
故直接从 1m ob-dataset-vol8 的同 close_time 行补正 L1 非 sigma 列，不重跑原始流。

补正范围：
  - 仅 1s 表中 close_time % 60000 == 0 的行，且 1m 同键有值（ob_f_missing != 1）；
  - 仅 L1 非 sigma 列（_expected_l1_names 去掉 close_time / ob_sigma_bps）；
  - sigma 派生列与 L2 时序列保持原样；若原 ob_missing=1 且补进 ob_mid，则置 ob_missing=0。

env:
  MONTHS       逗号分隔月份子集，留空=全部 17 个月
  PUBLISH      1=发布覆盖 byh850515/ob-fine-1s（默认 1）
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

from ob_fine_run import publish_dataset  # noqa: E402
from test_ob_fine import _expected_l1_names  # noqa: E402

T0 = time.time()
DATASET_1S = "byh850515/ob-fine-1s"
# L1 非 sigma 列：与 1m ob-dataset-vol8 futures 块同公式同口径
PATCH_COLS = [c for c in _expected_l1_names() if c not in ("close_time", "ob_sigma_bps")]
M1_RENAME = {("ob_f_" + c[3:] if c.startswith("ob_") else c): c for c in PATCH_COLS}
OUT_DIR = Path("/kaggle/working/ob_fine_patch")


def log(msg: str) -> None:
    print(f"[{time.time() - T0:7.1f}s] {msg}", flush=True)


def run(cmd: list[str], timeout: int = 1800) -> str:
    r = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8",
                       errors="replace", timeout=timeout)
    out = ((r.stdout or "") + "\n" + (r.stderr or "")).strip()
    if r.returncode != 0:
        raise SystemExit(f"cmd 失败 rc={r.returncode}: {' '.join(cmd[:6])} ... {out[-600:]}")
    return out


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
    publish = os.environ.get("PUBLISH", "1") == "1"
    log(f"PATCH months={len(months)} publish={publish} cols={len(PATCH_COLS)}")

    d1s, d1m = Path("/tmp/patch_1s"), Path("/tmp/patch_1m")
    d1s.mkdir(parents=True, exist_ok=True)
    d1m.mkdir(parents=True, exist_ok=True)
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    # 1m 月度文件（GitHub Release ob-dataset-vol8）
    run([sys.executable, str(HERE / "tools" / "fetch_release.py"),
         "--tag", "ob-dataset-vol8", "--pattern", "ob_BTCUSDT_20*.parquet",
         "--dest", str(d1m), "--jobs", "4"])
    miss = [m for m in months if not (d1m / f"ob_BTCUSDT_{m}.parquet").exists()]
    if miss:
        raise SystemExit(f"1m 月度文件缺失: {miss}")

    report: dict = {"months": {}, "errors": []}
    for m in months:
        t_m = time.time()
        name = f"ob_v8_BTCUSDT_1s_{m}.parquet"
        p1s = d1s / name
        if not p1s.exists() or p1s.stat().st_size == 0:
            run(["kaggle", "datasets", "download", "-d", DATASET_1S, "-f", name,
                 "-p", str(d1s), "--unzip", "-q"])
        schema1s = pl.scan_parquet(p1s).collect_schema()
        cols1s = list(schema1s.names())
        assert len(cols1s) == 91, (m, len(cols1s))
        f1s = pl.read_parquet(p1s)

        cols1m = ["close_time", "ob_f_missing"] + list(M1_RENAME.keys())
        m1 = (pl.read_parquet(d1m / f"ob_BTCUSDT_{m}.parquet", columns=cols1m)
              .rename(M1_RENAME | {"ob_f_missing": "_m1_missing"}))

        # 只拆出整分钟边界行做补正（~43k 行/月），再与其余秒拼接，避免整表宽 join
        is_bnd = pl.col("close_time") % 60_000 == 0
        bnd = f1s.filter(is_bnd)
        rest = f1s.filter(~is_bnd)
        j = bnd.select(["close_time", "ob_missing"] + PATCH_COLS).join(
            m1.filter(pl.col("_m1_missing") != 1).select(["close_time"] + PATCH_COLS),
            on="close_time", how="inner", suffix="_m1")
        assert j.height > 0, m
        filled = j.select(
            ["close_time"]
            + [pl.col(c + "_m1").cast(schema1s[c]).alias(c) for c in PATCH_COLS]
        )
        new_bnd = (bnd.drop(PATCH_COLS).join(filled, on="close_time", how="left")
                   .with_columns(
                       pl.when(pl.col("ob_mid").is_not_null() & (pl.col("ob_missing") == 1))
                       .then(pl.lit(0)).otherwise(pl.col("ob_missing")).alias("ob_missing")))
        # 保持原列序
        new_bnd = new_bnd.select(cols1s)
        out = pl.concat([rest, new_bnd], how="vertical_relaxed").sort("close_time")

        errs = []
        ct = out["close_time"]
        if not ct.is_sorted() or ct.n_unique() != out.height:
            errs.append("close_time sorted/unique")
        if ct.diff().drop_nulls().unique().to_list() != [1000]:
            errs.append("close_time diff != [1000]")
        mism = int((out["ob_mid"].is_null() != (out["ob_missing"] == 1)).sum())
        if mism:
            errs.append(f"ob_mid/ob_missing mismatch={mism}")
        fcols = [c for c in cols1s if schema1s[c] in (pl.Float32, pl.Float64)]
        nf = int(sum(out.select([pl.col(c).is_infinite().sum() + pl.col(c).is_nan().sum()
                                 for c in fcols]).row(0)))
        if nf:
            errs.append(f"nonfinite={nf}")
        if errs:
            log(f"  {m} ERRORS: {errs}")
            report["errors"].append({"month": m, "errors": errs})
        dst = OUT_DIR / name
        out.write_parquet(dst, compression="zstd", compression_level=3)
        report["months"][m] = {"rows": out.height, "patched_rows": j.height,
                               "bytes": dst.stat().st_size, "errors": errs}
        log(f"{m}: rows={out.height:,} patched={j.height:,} "
            f"mism={mism} nonfinite={nf} wall={time.time() - t_m:.1f}s")
        del f1s, m1, bnd, rest, j, filled, new_bnd, out

    (OUT_DIR / "patch_report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    files = sorted(OUT_DIR.glob("ob_v8_BTCUSDT_1s_*.parquet"))
    log(f"PATCHED {len(files)} files, errors={len(report['errors'])}")
    if report["errors"]:
        return 1
    if publish:
        # 发布前清理报告文件，只保留 17 个月度 parquet
        for extra in OUT_DIR.glob("*.json"):
            extra.unlink()
        publish_dataset(OUT_DIR, files, DATASET_1S,
                        f"ob-fine-1s patched {len(files)} monthly files at minute/hour boundaries")
        log("PUBLISHED")
    log("DONE")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
