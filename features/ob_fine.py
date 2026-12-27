#!/usr/bin/env python3
"""1s 细粒度盘口特征（L1 截面 + L2 时序），按小时流式构建。

定位
----
现役 1m `ob_v8`（185 列）由 `ob_features.build_l1` + `ob_rolling.build_l2` 生成；
1s 表沿用**同一套公式与列名**（futures 块，前缀 `ob_`，90 个特征列 + `close_time`），
只把网格从 60s 换成 1s：

  * 每小时原始 L2 事件流 -> `ob_reconstruct.reconstruct_state_sparse(
        bucket_ms=1000, all_buckets_from_base=True)` -> ±band 的 band + mid；
  * `sigma` = 过去 30 分钟 1s 对数收益 std（与 1m 的「30 个 1m 收益 std」同义，
    按日历时间 30m 滚动），shift(1) 防前视；跨小时由 hist_mid 传递；
  * vol8 分箱 + `_AGG` 与 1m 共享 `ob_features` 的实现（`l1_from_bin_agg`）；
  * 月度拼好后 reindex 到连续 1s 网格（缺秒 `ob_mid=null` + `ob_missing=1`）；
  * L2 的 `_1m` / `_5m` 差分 = shift(60) / shift(300) 行（与 1m 表的时间语义一致），
    5m / 15m 滚动仍按日历时间；vol bucket 的 7d / 60m 中位数在分钟边界子序列上算，
    `join_asof(backward)` 映射回 1s 行（严格因果，无前视）。

主键 `close_time = bucket + 1000`（Int64 ms，右闭）：bucket=t 的状态是第 t 秒内
最后一条消息之后、直到 t+1000 不再有消息，即该秒**收盘瞬间**的盘口。

半衰期约束（DATA_SPEC.md）：1s 盘口半衰期约 10s，只服务 H=3/5min，禁止进入
15m / 30m / 日线模型。
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

import polars as pl

_HERE = Path(__file__).resolve().parent
for _p in (str(_HERE), str(_HERE.parent / "orderbook")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import ob_features as of  # noqa: E402
import ob_rolling as orl  # noqa: E402
from ob_features import (  # noqa: E402
    _AGG, BIN_MODES, SIGMA_FLOOR, _bin_expr, l1_from_bin_agg,
)
from ob_reconstruct import reconstruct_state_sparse_checked  # noqa: E402

STEP_MS = 1000
SIGMA_WINDOW_MIN = 30
SIGMA_WINDOW = f"{SIGMA_WINDOW_MIN}m"


def band_mid_from_merged(merged: pl.DataFrame, band: float
                         ) -> tuple[pl.DataFrame, pl.DataFrame]:
    """(side, px, bucket, q) 状态 -> ±band 的 band 行 + 每桶 mid/spread（同 1m 口径）。"""
    q = merged.filter(pl.col("q") > 0)
    bb = q.filter(pl.col("side") == "bid").group_by("bucket").agg(
        pl.col("px").max().alias("best_bid"))
    ba = q.filter(pl.col("side") == "ask").group_by("bucket").agg(
        pl.col("px").min().alias("best_ask"))
    mb = (bb.join(ba, on="bucket", how="full", coalesce=True)
          .with_columns(((pl.col("best_bid") + pl.col("best_ask")) / 2).alias("mid"),
                        (pl.col("best_ask") - pl.col("best_bid")).alias("spread"))
          .filter(pl.col("best_bid").is_not_null() & pl.col("best_ask").is_not_null())
          .sort("bucket"))
    st = merged.join(mb.select(["bucket", "mid"]), on="bucket", how="left")
    band_df = st.filter(
        (pl.col("q") > 0)
        & (pl.col("px") >= pl.col("mid") * (1 - band))
        & (pl.col("px") <= pl.col("mid") * (1 + band))
    ).select(["bucket", "side", "px", "q", "mid"])
    return band_df, mb


def sigma_for_hour(hour_mid: pl.DataFrame, hist_mid: list[dict]) -> pl.DataFrame:
    """本小时每秒的 sigma(bps)：过去 30 分钟 1s 对数收益 std，shift(1) 防前视。

    hist_mid 只需带前 1 小时内的 (bucket, mid)；窗口不足 30 分钟的点用本小时
    sigma 中位数兜底（整小时都空则 SIGMA_FLOOR），与 1m 的 fill_null(median) 同义。
    """
    hm = hour_mid.select("bucket", "mid").unique(subset=["bucket"], keep="last")
    if hm.height == 0:
        return pl.DataFrame(schema={"bucket": pl.Int64, "sigma": pl.Float64})
    hist = (pl.DataFrame(hist_mid, schema={"bucket": pl.Int64, "mid": pl.Float64})
            if hist_mid else pl.DataFrame(schema={"bucket": pl.Int64, "mid": pl.Float64}))
    allm = pl.concat([hist, hm]).sort("bucket").unique(subset=["bucket"], keep="last")
    tmp = (allm.with_columns(pl.from_epoch(pl.col("bucket"), time_unit="ms").alias("_ts"))
           .with_columns((pl.col("mid") / pl.col("mid").shift(1)).log().mul(1e4).alias("r"))
           .rolling(index_column="_ts", period=SIGMA_WINDOW)
           .agg(pl.col("r").std(ddof=1).alias("sigma"))
           .drop("_ts")
           .with_columns(pl.col("sigma").shift(1).alias("sigma")))
    s = pl.concat([allm.select("bucket"), tmp], how="horizontal").filter(
        pl.col("bucket").is_in(hm["bucket"].to_list()))
    med = s["sigma"].median()
    if med is None or not med > 0:
        med = SIGMA_FLOOR
    return s.select("bucket", "sigma").with_columns(
        pl.col("sigma").fill_null(med).clip(lower_bound=SIGMA_FLOOR))


def bin_agg_hour(band: pl.DataFrame, sigma: pl.DataFrame,
                 bin_mode: str = of.DEFAULT_BIN_MODE) -> pl.DataFrame:
    """一小时 band -> (bucket, key) 分箱聚合（照搬 ob_features._AGG / _bin_expr）。"""
    edges = BIN_MODES[bin_mode][0]
    lf = (band.lazy()
          .with_columns(
              pl.when(pl.col("side") == "ask").then(1).otherwise(0)
              .cast(pl.Int8).alias("sc"),
              (((pl.col("px") - pl.col("mid")) / pl.col("mid")) * 1e4).abs().alias("d_bps"))
          .join(sigma.lazy(), on="bucket", how="left")
          .with_columns((pl.col("d_bps") / pl.col("sigma")).alias("scal"))
          .with_columns(_bin_expr(pl.col("scal"), edges).alias("b"))
          .with_columns((pl.col("sc") * 8 + pl.col("b")).cast(pl.Int16).alias("key")))
    return lf.group_by(["bucket", "key"]).agg(_AGG).collect()


def process_hour(df_raw: pl.DataFrame, band: float, hist_mid: list[dict],
                 bin_mode: str = of.DEFAULT_BIN_MODE,
                 profile: bool = False,
                 hour_start_ms: int | None = None) -> dict:
    """处理一个小时原始事件流 -> 该小时 L1 特征 + mid + 诊断信息。

    R2 每小时文件在整点前约 100ms 带一条初始快照，落在**上一小时最后一秒**
    的桶里（bucket = hour_start - 1000, close_time = hour_start）。该快照是
    限深的，档位数远少于上一小时末尾的真实盘口；若不去重，月度拼接的
    unique(keep="last") 会让它覆盖上一小时的正确行。传入 hour_start_ms 时
    丢弃 bucket < hour_start_ms 的越界桶（只保留本小时 [H, H+3600s) 的秒）。
    """
    t0 = time.time()
    timings: dict = {} if profile else {}
    merged, fallback = reconstruct_state_sparse_checked(
        df_raw, band=band, bucket_ms=STEP_MS, all_buckets_from_base=True,
        timings=timings if profile else None)
    t_rec = time.time() - t0
    band_df, mb = band_mid_from_merged(merged, band)
    del merged
    if hour_start_ms is not None:
        band_df = band_df.filter(pl.col("bucket") >= hour_start_ms)
        mb = mb.filter(pl.col("bucket") >= hour_start_ms)
    t_band = time.time() - t0 - t_rec
    sigma = sigma_for_hour(mb, hist_mid)
    bin_agg = bin_agg_hour(band_df, sigma, bin_mode=bin_mode)
    t_agg = time.time() - t0 - t_rec - t_band
    l1 = l1_from_bin_agg(bin_agg, mb, sigma, bin_mode=bin_mode, step_ms=STEP_MS)
    return {
        "l1": l1,
        "mid": mb.select("bucket", "mid"),
        "fallback": fallback,
        "band_rows": band_df.height,
        "mid_rows": mb.height,
        "agg_rows": bin_agg.height,
        "t_rec": round(t_rec, 2),
        "t_band": round(t_band, 2),
        "t_agg": round(t_agg, 2),
        "t_total": round(time.time() - t0, 2),
        "timings": {k: round(v, 2) for k, v in timings.items()},
    }


def _add_vol_bucket_1s(df: pl.DataFrame) -> pl.DataFrame:
    """波动自适应档：在分钟边界子序列上算 7d/60m 中位数，再因果映射回 1s 行。

    1m 表的 vol_* 是逐分钟统计；1s 表在 `close_time` 为整分钟的行上算同一统计
    （|1m 收益| 的 7d/60m 中位数，shift(1) 防前视），再用 `join_asof(backward)`
    映射到该分钟边界之后、下一个边界之前的秒（严格用过去信息，无前视）。
    """
    cols = ("ob_vol_med_7d_bps", "ob_vol_med_60m_bps", "ob_vol_ratio",
            "ob_vol_bucket", "ob_ret_vol_norm")
    md = (df.filter(pl.col("close_time") % 60_000 == 0)
            .select("close_time", pl.col("ob_ret_1m_bps").abs().alias("_absret")))
    if md.height == 0:
        return df.with_columns(
            [pl.lit(None, dtype=pl.Float64).alias(c) for c in cols[:3]]
            + [pl.lit(None, dtype=pl.Int8).alias("ob_vol_bucket"),
               pl.lit(None, dtype=pl.Float64).alias(cols[4])])
    src = md.with_columns(pl.from_epoch(pl.col("close_time"), time_unit="ms").alias("_ts"))
    m7 = src.rolling(index_column="_ts", period=orl.VOL_BASE_WIN).agg(
        pl.col("_absret").median().alias("_m7")).drop("_ts")
    m60 = src.rolling(index_column="_ts", period=orl.VOL_CUR_WIN).agg(
        pl.col("_absret").median().alias("_m60")).drop("_ts")
    ms = (pl.concat([md.select("close_time"), m7, m60], how="horizontal")
          .with_columns(pl.col("_m7").shift(1).alias("ob_vol_med_7d_bps"),
                        pl.col("_m60").alias("ob_vol_med_60m_bps"))
          .select("close_time", "ob_vol_med_7d_bps", "ob_vol_med_60m_bps")
          .sort("close_time"))
    out = df.join_asof(ms, on="close_time", strategy="backward")
    out = out.with_columns(
        (pl.col("ob_vol_med_60m_bps") / pl.col("ob_vol_med_7d_bps")).alias("ob_vol_ratio"))
    ratio = pl.col("ob_vol_ratio")
    bucket = pl.lit(len(orl.VOL_MULTS), dtype=pl.Int8)
    for i in range(len(orl.VOL_MULTS) - 1, -1, -1):
        bucket = pl.when(ratio < orl.VOL_MULTS[i]).then(
            pl.lit(i, dtype=pl.Int8)).otherwise(bucket)
    return out.with_columns(
        bucket.alias("ob_vol_bucket"),
        (pl.col("ob_ret_1m_bps") / pl.col("ob_vol_med_7d_bps")).alias("ob_ret_vol_norm"))


def build_l2_1s(df: pl.DataFrame, step_ms: int = STEP_MS) -> pl.DataFrame:
    """在 reindex 到连续 1s 网格的 L1 表上算 L2 时序特征（列名/口径与 1m 表同义）。"""
    n1m = max(1, 60_000 // step_ms)
    n5m = max(1, 300_000 // step_ms)
    df = df.with_columns(
        (pl.col("ob_mid").pct_change(n1m) * 1e4).alias("ob_ret_1m_bps"),
        ((pl.col("ob_impact_bid_bps_per_btc") + pl.col("ob_impact_ask_bps_per_btc"))
         / 2).alias("_impact"),
    )
    df = df.with_columns(
        (pl.col("ob_obi_total") - pl.col("ob_obi_total").shift(n1m)).alias("ob_dobi_1m"),
        (pl.col("ob_obi_total") - pl.col("ob_obi_total").shift(n5m)).alias("ob_dobi_5m"),
        (pl.col("ob_q_bid") - pl.col("ob_q_bid").shift(n1m)).alias("ob_ddepth_bid_1m"),
        (pl.col("ob_q_ask") - pl.col("ob_q_ask").shift(n1m)).alias("ob_ddepth_ask_1m"),
        (pl.col("ob_q_bid") - pl.col("ob_q_bid").shift(n5m)).alias("ob_ddepth_bid_5m"),
        (pl.col("ob_wmid_bps") - pl.col("ob_wmid_bps").shift(n1m)).alias("ob_dwmid_1m"),
        (pl.col("ob_spread_bps") - pl.col("ob_spread_bps").shift(n1m)).alias("ob_dspread_1m"),
    )
    for label, period in (("5m", "5m"), ("15m", "15m")):
        df = orl._add_rolling(df, label, period)
    df = df.with_columns(
        ((pl.col("ob_obi_total") - pl.col("ob_obi_mean_5m"))
         / pl.col("ob_obi_std_5m")).alias("ob_obi_z_5m"),
        ((pl.col("ob_obi_total") - pl.col("ob_obi_mean_15m"))
         / pl.col("ob_obi_std_15m")).alias("ob_obi_z_15m"),
        ((pl.col("ob_spread_bps") - pl.col("ob_spread_mean_15m"))
         / pl.col("ob_spread_std_15m")).alias("ob_spread_z_15m"),
    )
    df = _add_vol_bucket_1s(df)
    df = orl._sanitize(df.drop(["_impact"]))
    return df.with_columns([
        pl.col(c).cast(pl.Float32) for c in df.columns
        if c not in ("close_time", "ob_mid", "ob_missing", "ob_vol_bucket")
    ])


def assemble_month(l1_frames: list[pl.DataFrame], step_ms: int = STEP_MS) -> pl.DataFrame:
    """拼接逐小时 L1 -> 去重排序 -> 连续 1s reindex -> L2。"""
    if not l1_frames:
        raise SystemExit("没有可拼接的 L1 小时帧")
    l1 = (pl.concat(l1_frames, how="vertical_relaxed")
          .unique(subset=["close_time"], keep="last").sort("close_time"))
    data = orl._reindex(l1, step_ms=step_ms)
    return build_l2_1s(data, step_ms=step_ms)
