#!/usr/bin/env python3
"""币安**现货 1s K 线** L1 标准化管线：Vision 日/月 zip → 年度 parquet → Kaggle Dataset。

为什么走 Kaggle Dataset 而不是 GitHub Release
---------------------------------------------
现货 1s 约 2.2MB/天（zip）、86,400 根/天，单标的每年 ~800MB parquet，
远超 DATA_SPEC.md 的 ≤100MiB/年 GitHub Release 上限；因此发布到公开
Kaggle Dataset ``byh850515/vision-1s-spot``，消费端由
``quant_core.data.load_standard("L1", "kline", "1s", ...)`` 统一读取。

契约（与 1m `vision-base` 对齐）
--------------------------------
* 文件 ``{SYMBOL}_1s_spot_{YYYY}.parquet``，当年覆盖、跨年冻结；
* 8 列：``close_time``(Int64 ms, UTC 右闭 = bar 结束 +1ms = 下一秒起点)、
  OHLC / ``buy_vol`` / ``sell_vol`` (Float32)、``count`` (Int32)；
* 按 ``close_time`` 升序、无重复；1s 是 L1 原始序列，不设 horizon 限制。

用法
----
    python binance_vision/pipeline_1s.py smoke                  # 拉 1 天验证（~2.2MB）
    python binance_vision/pipeline_1s.py update --publish       # 补 UTC 昨天并发布版本
    python binance_vision/pipeline_1s.py backfill --start 2026-11-01 --end 2026-11-30 --publish
    python binance_vision/pipeline_1s.py audit

凭据：Kaggle Dataset 发布需 KAGGLE_USERNAME / KAGGLE_KEY；下载 Vision 不需要 token。
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import polars as pl

try:
    from binance_vision.pipeline_daily import (
        VISION, Unavailable, _download, _parse_date, _utc_yesterday,
        log, read_kline_zip,
    )
except ImportError:
    from pipeline_daily import (
        VISION, Unavailable, _download, _parse_date, _utc_yesterday,
        log, read_kline_zip,
    )

DATASET = os.environ.get("VISION_1S_DATASET", "byh850515/vision-1s-spot")
OUT_DIR = Path(os.environ.get("OUT_DIR", "/kaggle/working/vision_1s"))
DEFAULT_SYMBOL = "BTCUSDT"
EXPECTED_ROWS_PER_DAY = 86400
MIN_ROWS_PER_DAY = 10000
COLS = ["close_time", "open", "high", "low", "close",
        "buy_vol", "sell_vol", "count"]


def yearly_name(symbol: str, year: int) -> str:
    return f"{symbol}_1s_spot_{year}.parquet"


def read_1s_zip(raw: bytes) -> pl.DataFrame:
    """Vision 1s spot klines zip -> L1 8 列（close_time 右闭 +1ms，同 1m 口径）。"""
    df = read_kline_zip(raw)
    return df.select([
        pl.col("close_time").cast(pl.Int64),
        pl.col("open").cast(pl.Float32),
        pl.col("high").cast(pl.Float32),
        pl.col("low").cast(pl.Float32),
        pl.col("close").cast(pl.Float32),
        pl.col("buy_vol").cast(pl.Float32),
        pl.col("sell_vol").cast(pl.Float32),
        pl.col("count").cast(pl.Int32),
    ]).unique(subset=["close_time"], keep="last").sort("close_time")


def _url(symbol: str, granularity: str, period: str) -> str:
    return (f"{VISION}/spot/{granularity}/klines/{symbol}/1s/"
            f"{symbol}-1s-{period}.zip")


def fetch_day(symbol: str, d: date, retries: int = 3) -> pl.DataFrame:
    ds = d.isoformat()
    df = read_1s_zip(_download({"spot": _url(symbol, "daily", ds)}, ds, retries)["spot"])
    if df.height < MIN_ROWS_PER_DAY:
        raise Unavailable(f"{ds} 仅 {df.height} 行（< {MIN_ROWS_PER_DAY}）")
    return df


def fetch_month(symbol: str, year: int, month: int, retries: int = 3) -> pl.DataFrame:
    tag = f"{year}-{month:02d}"
    df = read_1s_zip(_download({"spot": _url(symbol, "monthly", tag)}, tag, retries)["spot"])
    n_days = (date(year + (month == 12), month % 12 + 1, 1) - date(year, month, 1)).days
    if df.height < MIN_ROWS_PER_DAY * n_days:
        raise Unavailable(f"{tag} 仅 {df.height} 行（< {MIN_ROWS_PER_DAY * n_days}）")
    return df


def covered_days(df: pl.DataFrame) -> set[date]:
    """从 close_time（右闭 = bar 结束 +1ms）还原覆盖的 UTC 日期集合。"""
    return {datetime.fromtimestamp((ct - 1) / 1000, timezone.utc).date()
            for ct in df["close_time"].to_list()}


def merge_year(symbol: str, year: int, df: pl.DataFrame, out_dir: Path = OUT_DIR) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / yearly_name(symbol, year)
    if path.exists():
        old = pl.read_parquet(path)
        df = pl.concat([old, df], how="vertical_relaxed")
    df = df.unique(subset=["close_time"], keep="last").sort("close_time")
    df.write_parquet(path, compression="zstd", compression_level=3)
    log(f"  {path.name}: {df.height:,} 行, {path.stat().st_size / 1e6:.1f} MB")
    return path


def write_metadata(out_dir: Path, dataset: str = DATASET) -> Path:
    files = sorted(out_dir.glob("*_1s_spot_*.parquet"))
    if not files:
        raise SystemExit(f"{out_dir} 没有 1s 年度 parquet，拒绝发布空数据集")
    meta = {
        "id": dataset,
        "title": "Binance Spot 1s Klines (L1 normalized)",
        "licenses": [{"name": "CC0-1.0"}],
        "resources": [
            {"path": p.name,
             "description": (f"{p.stem}: UTC Int64 ms close_time (bar end +1ms), "
                             "8 cols OHLC/buy_vol/sell_vol/count, yearly parquet")}
            for p in files
        ],
    }
    mp = out_dir / "dataset-metadata.json"
    mp.write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
    return mp


def publish_dataset(out_dir: Path, dataset: str = DATASET, message: str = "") -> None:
    """创建或更新公开 Kaggle Dataset（parquet 保持原样，不转 CSV）。"""
    write_metadata(out_dir, dataset)
    cmd = ["kaggle", "datasets", "version", "-p", str(out_dir), "-m",
           message or f"update {datetime.now(timezone.utc).date()}"]
    r = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8",
                       errors="replace")
    out = (r.stdout + "\n" + r.stderr).strip()
    if r.returncode == 0:
        log(f"[kaggle] version OK: {dataset}")
        return
    # 首次发布（Dataset 尚不存在）时 version 会以裸 CreateDatasetVersion 失败，回退 create
    log(f"[kaggle] version 失败 rc={r.returncode}，尝试 create：{out[-300:]}")
    r2 = subprocess.run(["kaggle", "datasets", "create", "-p", str(out_dir), "-u"],
                        capture_output=True, text=True, encoding="utf-8", errors="replace")
    out2 = (r2.stdout + "\n" + r2.stderr).strip()
    if r2.returncode == 0:
        log(f"[kaggle] create OK: {dataset}")
        return
    raise SystemExit(
        f"kaggle datasets create failed rc={r2.returncode}: {out2[-800:]}\n"
        f"--- version output ---\n{out[-400:]}")


def cmd_smoke(args) -> int:
    d = _parse_date(args.date) if args.date else _utc_yesterday()
    df = fetch_day(args.symbol, d)
    log(f"smoke {args.symbol} {d}: {df.height:,} 行, 列={list(df.columns)}")
    log(f"  close_time {df['close_time'][0]} .. {df['close_time'][-1]} "
        f"(diff={df['close_time'].diff().drop_nulls().unique().to_list()})")
    log(f"  close p50={df['close'].median():.2f}, count sum={df['count'].sum():,}")
    if args.out:
        merge_year(args.symbol, d.year, df, Path(args.out))
    return 0


def cmd_update(args) -> int:
    """补 UTC 昨天（或 DATE）并并入当年文件；源站未发布（Unavailable）由调用方决定跳过。"""
    d = _parse_date(args.date) if args.date else _utc_yesterday()
    df = fetch_day(args.symbol, d)
    merge_year(args.symbol, d.year, df, OUT_DIR)
    if args.publish:
        publish_dataset(OUT_DIR, args.dataset, f"update {args.symbol} through {d}")
    return 0


def _month_plan(start: date, end: date) -> list[tuple[str, object]]:
    """整月用月度 zip（1 次请求换 30 天），边界不完整月用日度 zip。"""
    plan: list[tuple[str, object]] = []
    cur = date(start.year, start.month, 1)
    while cur <= end:
        nxt = date(cur.year + (cur.month == 12), cur.month % 12 + 1, 1)
        last = nxt - timedelta(days=1)
        if start <= cur and last <= end:
            plan.append(("month", (cur.year, cur.month)))
        else:
            d = max(start, cur)
            while d <= min(end, last):
                plan.append(("day", d))
                d += timedelta(days=1)
        cur = nxt
    return plan


def cmd_backfill(args) -> int:
    start = _parse_date(args.start)
    end = _parse_date(args.end) if args.end else _utc_yesterday()
    plan = _month_plan(start, end)
    log(f"backfill {args.symbol} {start}..{end}: {len(plan)} jobs, out={OUT_DIR}")
    failed = []
    cur_year = None
    buf: list[pl.DataFrame] = []

    def flush() -> None:
        nonlocal buf
        if buf and cur_year is not None:
            merge_year(args.symbol, cur_year, pl.concat(buf, how="vertical_relaxed"), OUT_DIR)
            buf = []

    for i, (kind, item) in enumerate(plan, 1):
        year = item[0] if kind == "month" else item.year
        if cur_year is not None and year != cur_year:
            flush()  # 按年流式落盘：峰值内存只保留一年，不把 7 年 1s 全堆在 RAM
        cur_year = year
        try:
            df = (fetch_month(args.symbol, *item) if kind == "month"
                  else fetch_day(args.symbol, item))
            buf.append(df)
            if i % 10 == 0 or i == len(plan):
                log(f"  {i}/{len(plan)} ok ({year})")
        except (Exception, SystemExit) as e:  # _download 重试耗尽会抛 SystemExit，别让一天拖垮整轮回补
            failed.append((kind, item, str(e)[:120]))
            log(f"  {i}/{len(plan)} FAIL {kind} {item}: {str(e)[:120]}")
    flush()
    if failed:
        log(f"backfill 完成但有 {len(failed)} 个失败区间，重跑同一命令可续传")
        return 1
    if args.publish:
        publish_dataset(OUT_DIR, args.dataset,
                        f"backfill {args.symbol} {start}..{end}")
    return 0


def cmd_audit(args) -> int:
    for p in sorted(OUT_DIR.glob("*_1s_spot_*.parquet")):
        lf = pl.scan_parquet(p)
        n = lf.select(pl.len()).collect().item()
        lo, hi = lf.select(pl.col("close_time").min().alias("lo"),
                           pl.col("close_time").max().alias("hi")).collect().row(0)
        days = len(covered_days(lf.select("close_time").collect()))
        log(f"{p.name}: {n:,} 行, {days} 天, {lo}..{hi}, {p.stat().st_size / 1e6:.1f} MB")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=("smoke", "update", "backfill", "audit"))
    ap.add_argument("--symbol", default=DEFAULT_SYMBOL)
    ap.add_argument("--date", help="smoke/update: 指定 UTC 日期")
    ap.add_argument("--start", help="backfill: 起始日")
    ap.add_argument("--end", help="backfill: 结束日（默认 UTC 昨天）")
    ap.add_argument("--out", help="smoke: 指定输出目录（默认不落盘）")
    ap.add_argument("--publish", action="store_true", help="发布/更新 Kaggle Dataset")
    ap.add_argument("--dataset", default=DATASET)
    args = ap.parse_args()
    t0 = time.time()
    rc = {"smoke": cmd_smoke, "update": cmd_update,
          "backfill": cmd_backfill, "audit": cmd_audit}[args.cmd](args)
    log(f"done in {time.time() - t0:.1f}s rc={rc}")
    return rc


if __name__ == "__main__":
    sys.exit(main())
