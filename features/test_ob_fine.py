#!/usr/bin/env python3
"""1s 细粒度盘口特征管线回归测试（合成数据，无随机）。

覆盖：
  1. process_hour：原始 1s 事件流 -> 稀疏重建 -> band/mid -> sigma -> vol8 分箱
     -> L1，列名/列数/主键语义/无重复/数值正确；
  2. assemble_month：拼接去重 -> 连续 1s reindex（缺秒 ob_missing=1）-> L2，
     列名与 1m 表的 futures 块同义（ob_*，91 列），差分按时间语义（shift 60/300）；
  3. sigma：过去 30 分钟 1s 对数收益 std 且 shift(1) 防前视（与手算一致）；
  4. vol bucket：分钟边界子序列统计 + join_asof(backward) 映射，严格因果。
"""
import math
import sys
from pathlib import Path

import numpy as np
import polars as pl

FEAT = Path(__file__).resolve().parent
for _p in (str(FEAT), str(FEAT.parent / "orderbook")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import ob_fine as ofine  # noqa: E402
from ob_fine import (assemble_month, build_l2_1s, process_hour,  # noqa: E402
                     sigma_for_hour)

T0 = 1_700_000_040_000  # 60000 与 1000 的整数倍（整分钟边界）
BASE = 100_000.0
BAND = 0.003
GAP_SEC = 500


def _raw_events(t0: int, n_sec: int = 900, gap_sec: int = GAP_SEC) -> pl.DataFrame:
    """合成 1s 原始 L2 事件流：每秒一条挂单更新，每 10 秒顶档上移 0.1。"""
    ev = []
    for d in (0.05, 0.5, 5.0, 50.0, 200.0):
        ev.append((t0, "snapshot", "bid", BASE - d, 2.0))
        ev.append((t0, "snapshot", "ask", BASE + d, 3.0))
    shift = 0.0
    for i in range(n_sec):
        if i == gap_sec:
            continue
        t = t0 + i * 1000 + 100
        if i > 0 and i % 10 == 0:
            old = shift
            shift = round(shift + 0.1, 4)
            ev.append((t, "update", "bid", BASE - 0.05 + old, 0.0))
            ev.append((t, "update", "ask", BASE + 0.05 + old, 0.0))
            ev.append((t, "update", "bid", BASE - 0.05 + shift, 2.0))
            ev.append((t, "update", "ask", BASE + 0.05 + shift, 3.0))
        else:
            ev.append((t, "update", "bid", BASE - 0.05 + shift, 2.0 + (i % 3)))
    return pl.DataFrame({
        "side": [e[2] for e in ev],
        "price": [str(e[3]) for e in ev],
        "quantity": [str(e[4]) for e in ev],
        "event_time": [e[0] for e in ev],
        "event_type": [e[1] for e in ev],
    })


def _expected_l1_names() -> list[str]:
    names = ["close_time", "ob_mid"]
    for metric, pre, suf in (("q", "ob_q_", ""), ("n", "ob_n_", ""),
                             ("vwap", "ob_vwap_", "_bps")):
        for s in ("bid", "ask"):
            for b in ("v0", "v1", "v2", "v3", "v4"):
                names.append(f"{pre}{s}_{b}{suf}")
    names += ["ob_sigma_bps",
              "ob_q_bid", "ob_n_bid", "ob_qmax_bid", "ob_qmax_dist_bps_bid",
              "ob_q_ask", "ob_n_ask", "ob_qmax_ask", "ob_qmax_dist_bps_ask",
              "ob_spread_bps", "ob_obi_total", "ob_obi_v0", "ob_obi_near",
              "ob_obi_far", "ob_wmid_bps", "ob_impact_bid_bps_per_btc",
              "ob_impact_ask_bps_per_btc", "ob_depth_conc_bid",
              "ob_depth_conc_ask", "ob_levels_ratio", "ob_qmean_bid",
              "ob_qmean_ask", "ob_hhi_bid", "ob_hhi_ask", "ob_qmax_ratio_bid",
              "ob_qmax_ratio_ask", "ob_qcv_bid", "ob_qcv_ask", "ob_obi_tilt",
              "ob_impact_imb"]
    return names


L2_NAMES = [
    "ob_missing", "ob_ret_1m_bps", "ob_dobi_1m", "ob_dobi_5m",
    "ob_ddepth_bid_1m", "ob_ddepth_ask_1m", "ob_ddepth_bid_5m",
    "ob_dwmid_1m", "ob_dspread_1m",
    "ob_rv_5m_bps", "ob_obi_mean_5m", "ob_obi_std_5m", "ob_spread_mean_5m",
    "ob_spread_std_5m", "ob_impact_mean_5m",
    "ob_rv_15m_bps", "ob_obi_mean_15m", "ob_obi_std_15m", "ob_spread_mean_15m",
    "ob_spread_std_15m", "ob_impact_mean_15m",
    "ob_obi_z_5m", "ob_obi_z_15m", "ob_spread_z_15m",
    "ob_vol_med_7d_bps", "ob_vol_med_60m_bps", "ob_vol_ratio",
    "ob_vol_bucket", "ob_ret_vol_norm",
]


def test_process_hour_l1_schema_and_values():
    df = _raw_events(T0)
    res = process_hour(df, band=BAND, hist_mid=[])
    l1 = res["l1"]
    assert res["fallback"] is False
    assert l1.columns == _expected_l1_names(), l1.columns
    assert len(set(l1.columns)) == l1.width
    assert l1.height == 899
    assert l1["close_time"].is_sorted()
    assert l1["close_time"].n_unique() == l1.height
    # close_time = bucket + 1000（右闭），且第一秒 = T0 + 1000
    assert l1["close_time"][0] == T0 + 1000
    # mid：第 0 秒 = BASE，第 10 秒起 = BASE + 0.1
    row0 = l1.filter(pl.col("close_time") == T0 + 1000)
    row10 = l1.filter(pl.col("close_time") == T0 + 11_000)
    assert row0["ob_mid"][0] == BASE
    assert abs(row10["ob_mid"][0] - (BASE + 0.1)) < 1e-9
    # spread 0.1 -> 0.01 bps
    assert abs(row0["ob_spread_bps"][0] - 0.01) < 1e-5
    # sigma 非空且不低于下限
    assert l1["ob_sigma_bps"].null_count() == 0
    assert l1["ob_sigma_bps"].min() >= 0.5
    # 缺失的第 500 秒不产生行
    assert l1.filter(pl.col("close_time") == T0 + GAP_SEC * 1000 + 1000).height == 0
    # 带内档位：0.05/0.5/5/50/200 全在 ±0.3%（±300）内 -> 每侧 5 档
    assert row0["ob_n_bid"][0] == 5 and row0["ob_n_ask"][0] == 5
    assert abs(row0["ob_q_bid"][0] - 10.0) < 1e-4


def test_assemble_month_reindex_and_l2():
    df = _raw_events(T0)
    res = process_hour(df, band=BAND, hist_mid=[])
    out = assemble_month([res["l1"]])
    assert out.width == 91, out.width
    assert out.columns == _expected_l1_names() + L2_NAMES, out.columns
    assert len(set(out.columns)) == out.width
    # 连续 1s 网格：首尾 = 第一个/最后一个有事件的秒的 close_time
    assert out["close_time"][0] == T0 + 1000
    assert out["close_time"][-1] == T0 + 900 * 1000
    assert out["close_time"].diff().drop_nulls().unique().to_list() == [1000]
    # 缺秒被补成 null 行并标记
    assert out["ob_missing"].sum() == 1
    gap_row = out.filter(pl.col("ob_missing") == 1)
    assert gap_row["close_time"][0] == T0 + GAP_SEC * 1000 + 1000
    assert gap_row["ob_mid"].null_count() == 1
    assert out["ob_missing"].dtype == pl.Int8
    assert out["ob_vol_bucket"].dtype == pl.Int8
    assert out["ob_mid"].dtype == pl.Float64
    # 1m 收益 = 60 行前的 pct_change
    t60 = T0 + 1000 + 60 * 1000
    r60 = out.filter(pl.col("close_time") == t60)
    prev = out.filter(pl.col("close_time") == t60 - 60_000)
    exp = (r60["ob_mid"][0] / prev["ob_mid"][0] - 1) * 1e4
    assert abs(r60["ob_ret_1m_bps"][0] - exp) < 1e-4
    assert out["ob_ret_1m_bps"][:60].null_count() == 60
    # 差分语义：ob_dobi_1m = obi(t) - obi(t-60s)
    assert abs(r60["ob_dobi_1m"][0]
               - (r60["ob_obi_total"][0] - prev["ob_obi_total"][0])) < 1e-5
    # 滚动窗口存在且非全空
    assert out["ob_obi_mean_5m"].null_count() < out.height
    assert out["ob_vol_bucket"].null_count() == 0
    # 非空值里无 inf/nan（空值是缺秒/前视保护造成的 null，允许）
    for c in out.columns:
        if out[c].dtype in (pl.Float32, pl.Float64):
            v = out[c].drop_nulls().to_numpy()
            assert np.isfinite(v).all(), c


def test_assemble_month_dedups_overlapping_hour_frames():
    """相邻小时帧若在边界秒重叠，keep last 去重，不产生重复行。"""
    df = _raw_events(T0, n_sec=120, gap_sec=-1)
    r = process_hour(df, band=BAND, hist_mid=[])
    out = assemble_month([r["l1"], r["l1"]])
    assert out["close_time"].n_unique() == out.height
    assert out["close_time"].diff().drop_nulls().unique().to_list() == [1000]


def test_sigma_matches_manual_rolling_and_shift():
    """sigma = 过去 30 分钟 1s 对数收益 std 且 shift(1)（不含当前行收益）。"""
    n_hist, n_hour = 300, 100
    hist_mid = [{"bucket": T0 - (n_hist - i) * 1000, "mid": 100.0 + 1.0 * i}
                for i in range(n_hist)]
    hour_mid = pl.DataFrame({
        "bucket": [T0 + i * 1000 for i in range(n_hour)],
        "mid": [100.0 + 1.0 * (n_hist + i) for i in range(n_hour)],
    })
    sig = sigma_for_hour(hour_mid, hist_mid)
    assert sig.columns == ["bucket", "sigma"]
    assert sig.height == n_hour
    allm = pl.concat([
        pl.DataFrame(hist_mid, schema={"bucket": pl.Int64, "mid": pl.Float64}),
        hour_mid,
    ]).sort("bucket")
    r = np.log(allm["mid"].to_numpy() / allm["mid"].shift(1).to_numpy()) * 1e4
    # 第 k 个本小时桶：r 序列下标 n_hist+k；shift(1) 后只用 r[0..n_hist+k-1]
    # （窗口 30m 覆盖全部 400 行；std ddof=1 跳过开头的 nan）
    for k in (0, 1, 10, n_hour - 1):
        idx = n_hist + k
        exp = np.nanstd(r[:idx], ddof=1)
        got = sig.filter(pl.col("bucket") == T0 + k * 1000)["sigma"][0]
        assert math.isclose(got, exp, rel_tol=1e-6), (k, got, exp)


def test_vol_bucket_on_minute_boundary_subseries_is_causal():
    """vol 统计在分钟边界算 + join_asof(backward) 映射到秒：无前视、值正确。"""
    n_min = 5
    ts = [T0 + i * 1000 for i in range(n_min * 60)]
    # |ret| 恒定 2.0：中位数=2.0（首分钟 shift(1) 为 null）
    df = pl.DataFrame({
        "close_time": ts,
        "ob_ret_1m_bps": pl.Series([2.0] * len(ts), dtype=pl.Float64),
    })
    out = ofine._add_vol_bucket_1s(df)
    # 整分钟行（close_time % 60000 == 0）出现在 T0+60000..T0+240000
    mb = out.filter(pl.col("close_time") % 60_000 == 0)
    # 第一个分钟边界（T0）：shift(1) 后仍为 null（没有更早的分钟统计）
    first = mb.filter(pl.col("close_time") == T0)
    assert first["ob_vol_med_7d_bps"].null_count() == 1
    # 第 2 个分钟边界起 = 2.0（用的是上一个分钟边界的统计，不含当前）
    second = mb.filter(pl.col("close_time") == T0 + 60_000)
    assert abs(second["ob_vol_med_7d_bps"][0] - 2.0) < 1e-12
    assert abs(second["ob_vol_med_60m_bps"][0] - 2.0) < 1e-12
    assert abs(second["ob_vol_ratio"][0] - 1.0) < 1e-12
    assert second["ob_vol_bucket"][0] == 2       # ratio=1.0 -> [1.0, 1.25) 档
    assert abs(second["ob_ret_vol_norm"][0] - 1.0) < 1e-12
    # 分钟内的秒（T0+60000+30s）沿用该分钟边界的值（不偷看本分钟结束）
    mid = out.filter(pl.col("close_time") == T0 + 60_000 + 30_000)
    assert abs(mid["ob_vol_med_7d_bps"][0] - 2.0) < 1e-12
    # 把最后一分钟之后的 ret 改成 100，前面已输出的值必须不变（严格因果）
    df2 = df.with_columns(
        pl.when(pl.col("close_time") >= T0 + 240_000)
        .then(pl.lit(100.0)).otherwise(pl.col("ob_ret_1m_bps")).alias("ob_ret_1m_bps"))
    out2 = ofine._add_vol_bucket_1s(df2)
    head = out.filter(pl.col("close_time") < T0 + 240_000)
    head2 = out2.filter(pl.col("close_time") < T0 + 240_000)
    for c in ("ob_vol_med_7d_bps", "ob_vol_med_60m_bps", "ob_vol_ratio",
              "ob_vol_bucket"):
        assert head[c].to_list() == head2[c].to_list(), c
    # 改动后的行 ret_vol_norm 立刻反映 100/2=50
    last = out2.filter(pl.col("close_time") == T0 + 240_000)
    assert abs(last["ob_ret_vol_norm"][0] - 50.0) < 1e-12


def test_build_l2_1s_requires_continuous_grid():
    """build_l2_1s 假定输入是连续 1s 网格（reindex 之后）：直接喂稀疏表不应崩。"""
    df = _raw_events(T0, n_sec=120, gap_sec=-1)
    r = process_hour(df, band=BAND, hist_mid=[])
    out = build_l2_1s(r["l1"])
    assert out.width == 62 + len(L2_NAMES) - 1   # 无 ob_missing（reindex 才加）
    assert out.columns == _expected_l1_names() + [
        c for c in L2_NAMES if c != "ob_missing"]


def test_process_hour_drops_leading_snapshot_of_previous_second():
    """R2 小时文件在整点前带初始快照，落在上一小时最后一秒；hour_start_ms 必须剔除。

    否则月度 unique(close_time, keep="last") 会用限深快照覆盖上一小时末尾的真实盘口。
    """
    h0 = T0
    raw = _raw_events(h0, n_sec=120, gap_sec=-1)
    # 模拟下一小时文件开头：整点前 110ms 的一条限深快照（只有 1 档）
    lead = pl.DataFrame({
        "side": ["bid", "ask"],
        "price": [str(BASE - 0.05), str(BASE + 0.05)],
        "quantity": ["1.0", "1.0"],
        "event_time": [h0 - 110, h0 - 110],
        "event_type": ["snapshot", "snapshot"],
    })
    df = pl.concat([lead, raw], how="vertical")
    r = process_hour(df, band=BAND, hist_mid=[], hour_start_ms=h0)
    assert int(r["l1"]["close_time"].min()) == h0 + 1000
    assert int(r["mid"]["bucket"].min()) == h0
    assert (r["l1"]["close_time"] % 1000 == 0).all()

