#!/usr/bin/env python3
"""同一原始 R2 小时文件上的 1m vs 1s 重建对照（Kaggle 诊断入口）。

目的：定位 1s ob-fine-1s 与 1m ob-dataset-vol8 在整小时边界的 core 列差异
是「同一份原始数据的算法差异」还是「两侧消费的原始数据/小时切分不同」。
"""
from __future__ import annotations

import datetime as dt
import os
import sys
import time
from pathlib import Path

import polars as pl

HERE = Path(__file__).resolve().parent
for _p in (str(HERE), str(HERE / "orderbook"), str(HERE / "features")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from build_minute_snapshots import process_hour as m1_process_hour  # noqa: E402
from ob_fine import (assemble_month, band_mid_from_merged,  # noqa: E402
                     process_hour as s1_process_hour)
from ob_fine_run import fetch_hour, make_client  # noqa: E402
from ob_reconstruct import reconstruct_state, reconstruct_state_sparse_checked  # noqa: E402

T0 = time.time()
BAND = float(os.environ.get("BAND", "0.003"))
HOURS = os.environ.get("HOURS", "1788224400000,1788231600000")


def log(msg: str) -> None:
    print(f"[{time.time() - T0:7.1f}s] {msg}", flush=True)


def main() -> int:
    api_key = os.environ["CHD_API_KEY"]
    cl, bucket = make_client(api_key)
    for ct_ms in (int(x) for x in HOURS.split(",") if x.strip()):
        h_start = ct_ms - 3_600_000
        d = dt.datetime.fromtimestamp(h_start / 1000, dt.timezone.utc)
        day, hour = d.date().isoformat(), d.hour
        log(f"=== close_time={ct_ms} raw hour {day} {hour:02d} ===")
        p = fetch_hour(cl, bucket, day, hour, "binance_futures", "BTCUSDT")
        if p is None:
            log("  FETCH FAILED")
            continue
        raw = pl.read_parquet(p).select(
            ["side", "price", "quantity", "event_time", "event_type"])
        log(f"  raw rows={raw.height:,} event_time range="
            f"{raw['event_time'].min()}..{raw['event_time'].max()} "
            f"snapshots={int((raw['event_type'] == 'snapshot').sum()):,}")

        # 1m dense 参考（与 ob-dataset-vol8 的 build_minute_snapshots --mode dense 一致）
        m1_band, m1_mid = m1_process_hour(p, BAND, mode="dense")
        r1 = m1_mid.filter(pl.col("bucket") == h_start).to_dicts()
        # 1s sparse 重建：检查最后 1 秒的 band 行数与 mid
        merged, fb = reconstruct_state_sparse_checked(
            raw, band=BAND, bucket_ms=1000, all_buckets_from_base=True)
        s1_band, s1_mid = band_mid_from_merged(merged, BAND)
        last_sec = ct_ms - 1000
        r2 = s1_mid.filter(pl.col("bucket") == last_sec).to_dicts()
        b1 = m1_band.filter(pl.col("bucket") == h_start)
        b2 = s1_band.filter(pl.col("bucket") == last_sec)
        log(f"  1m dense @ {h_start}: {r1} band_rows={b1.height} "
            f"q_bid={b1.filter(pl.col('side') == 'bid')['q'].sum():.3f} "
            f"n_bid={b1.filter(pl.col('side') == 'bid').height}")
        log(f"  1s sparse fallback={fb} @ {last_sec}: {r2} band_rows={b2.height} "
            f"q_bid={b2.filter(pl.col('side') == 'bid')['q'].sum():.3f} "
            f"n_bid={b2.filter(pl.col('side') == 'bid').height}")
        # 1s dense 参考：排除 sparse 窗口裁剪嫌疑
        dense = reconstruct_state(raw, bucket_ms=1000)
        q = dense.filter((pl.col("bucket") == last_sec) & (pl.col("q") > 0))
        mb = q.group_by("side").agg(
            pl.col("px").max().alias("best_bid"), pl.col("px").min().alias("best_ask"))
        log(f"  1s dense @ {last_sec}: rows={q.height} "
            f"bid_max={q.filter(pl.col('side') == 'bid')['px'].max()} "
            f"ask_min={q.filter(pl.col('side') == 'ask')['px'].min()}")
        # 下一小时文件开头的初始快照会落在上一小时最后一秒的桶里；
        # 检查本小时首桶（h_start - 1000）是否就是被 keep="last" 覆盖的那一行。
        first_bucket = h_start - 1000
        b2_first = s1_band.filter(pl.col("bucket") == first_bucket)
        log(f"  1s sparse @ first_bucket {first_bucket} (=-1s): "
            f"band_rows={b2_first.height} "
            f"q_bid={b2_first.filter(pl.col('side') == 'bid')['q'].sum():.3f} "
            f"n_bid={b2_first.filter(pl.col('side') == 'bid').height}")
        del raw, m1_band, m1_mid, merged, s1_band, s1_mid, dense

    # 修复验证：相邻两小时用 hour_start_ms 过滤后拼接，检查整小时边界行
    fixed_frames = []
    hours_list = [int(x) for x in HOURS.split(",") if x.strip()]
    for ct_ms in hours_list[:2]:
        h_start = ct_ms - 3_600_000
        d = dt.datetime.fromtimestamp(h_start / 1000, dt.timezone.utc)
        day, hour = d.date().isoformat(), d.hour
        p = fetch_hour(cl, bucket, day, hour, "binance_futures", "BTCUSDT")
        raw = pl.read_parquet(p).select(
            ["side", "price", "quantity", "event_time", "event_type"])
        res = s1_process_hour(raw, band=BAND, hist_mid=[], hour_start_ms=h_start)
        fixed_frames.append(res["l1"])
        log(f"  FIXED hour {day} {hour:02d}: l1_rows={res['l1'].height} "
            f"min_ct={res['l1']['close_time'].min()} max_ct={res['l1']['close_time'].max()}")
    feat = assemble_month(fixed_frames)
    mid_ct = int(HOURS.split(",")[0])
    row = feat.filter(pl.col("close_time") == mid_ct).select(
        "close_time", "ob_mid", "ob_q_bid", "ob_n_bid", "ob_q_ask", "ob_n_ask").to_dicts()
    log(f"  FIXED assembled @ {mid_ct}: {row}")
    log("DONE")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
