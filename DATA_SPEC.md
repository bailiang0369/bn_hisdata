# L0 / L1 / L2 数据规范（资产 × 粒度 × 层）

> 2026-12-24 建立（Phase 2）。与 `quant/kaggle_tools/quant_core/data/spec.py` 同步，
> 下游统一通过 `quant_core.data.load_standard()` / `load_raw()` 读取，不关心载体。
> 已有产物的 schema、对齐与踩坑仍以 [`DATA_ACCESS.md`](DATA_ACCESS.md) 为准。

## 1. 分层与命名

| 层 | 定义 | 命名 | 时间列 | 更新语义 |
|---|---|---|---|---|
| `L0 raw` | 不可变原始下载：Vision 日/月 zip、1s 逐笔、L2 depth diff、PF 链上日志 | 按数据源 × 年月，只留 `_data_cache/raw/` 或 Kaggle Dataset，**不进 Git** | 源端原始 | 只追加 |
| `L1 normalized` | 统一 schema 的标准化 parquet（OHLC、主动买卖量、成交笔数） | `{SYMBOL}_{gran}_{market}_{YYYY}.parquet` | `close_time`（Int64 ms UTC 右闭） | **当年覆盖、跨年冻结** |
| `L2 features` | 衍生特征集（vol8 盘口 185 列等） | `{FEATSET}_{SYMBOL}_{gran}_{YYYY-MM}.parquet` + 全窗口合并文件 | `close_time`（同 L1，可直接 join） | 当月覆盖、跨月冻结 |

- 1m 现有资产名 `{SYMBOL}_1m_klines_{YYYY}.parquet`、`ob_{SYMBOL}_{YYYY-MM}.parquet`
  保持兼容，不重命名（详见 `DATA_ACCESS.md` §3.1 / §3.3）。
- 新增 1s 现货：`{SYMBOL}_1s_spot_{YYYY}.parquet`（**只有现货有 1s K 线**，合约 `futures/um/.../1s` 实测 404）。
- 新增细粒度 LOB：`{FEATSET}_{SYMBOL}_{10s,1s}_{YYYY-MM}.parquet`，`FEATSET` 默认 `ob_v8`，
  分箱口径与现役 vol8 一致；原始窄带快照用 `{SYMBOL}_{gran}_band_{YYYY-MM}.parquet` 存 L0/L1。

## 2. 载体选择（按单资产年体量）

| 年体量 | 载体 | 原因 |
|---|---|---|
| **≤ 100 MiB/年** | GitHub Release（公开仓 `bailiang0369/bn_hisdata`） | 单文件小、免 token 直链、版本与 tag 一一对应 |
| **> 100 MiB/年** | **Kaggle Dataset** | 1s 现货约 2.5 MB/天 ≈ 0.9 GB/年；细 LOB 更大，超 GitHub Release 2GB 单资产上限 |

当前规格表（`quant_core.data.spec_table()`）：

| layer | kind | gran | 载体 | source | 半衰期 / horizon 上限 |
|---|---|---|---|---|---|
| L1 | kline | 1m | GitHub Release | `vision-base` | 无 |
| L1 | kline | 1s | Kaggle Dataset | `byh850515/vision-1s-spot` | 无（原始 K 线，不限制） |

1s 现货处理管线已实现：`binance_vision/pipeline_1s.py`（Vision spot 1s 日/月 zip →
8 列 L1 标准化年度 parquet → `byh850515/vision-1s-spot`），Kaggle 入口为
`binance_vision/kaggle/pipeline_1s_run.py`（`bn_bt/kaggle_launcher.py` 的
`PROJECTS["vision1s"]`）。单日冒烟实测 `BTCUSDT 2026-12-20`：86,400 行、
`close_time` 严格 1000ms 递增，与 1m `vision-base` 的右闭语义一致。
2017-08~2026-12-23 已全量发布到 `byh850515/vision-1s-spot`（BTCUSDT/ETHUSDT 各 10 个年度
parquet `*_1s_spot_{YYYY}.parquet`，共 20 个文件、约 6.84 GB；2024 起逐年行数=天数×86,400，
2020~2023 因源端零星维护缺口分别少 0.24%~0.52%）。
| L2 | lob | 1m | GitHub Release | `ob-dataset-vol8` | 无 |
| L2 | lob | 10s | Kaggle Dataset | `byh850515/ob-fine-10s` | 30s / **H ≤ 5min** |
| L2 | lob | 1s | Kaggle Dataset | `byh850515/ob-fine-1s` | 10s / **H ≤ 5min** |

Kaggle Dataset 的 `dataset-metadata.json` / 发布说明必须写明：
`half_life_sec`、`max_horizon_min`、`time_col`、`close_time` 右闭语义、以及「仅服务 H=3/5」。

1s 细粒度盘口特征管线已实现：`features/ob_fine.py`（1s sparse 重建 → ±band+mid →
30 分钟 1s 对数收益 std 的 sigma → vol8 分箱 → `l1_from_bin_agg` → 月度连续 1s reindex →
L2；列名/公式与 1m `ob_v8` futures 块同义，91 列 = `close_time` + 90 个 `ob_*`，
`_1m/_5m` 差分 = shift 60/300 行，vol bucket 在分钟边界子序列上算后 `join_asof` 映射回秒）
+ 顶层 Kaggle 入口 `ob_fine_run.py`（`PROJECTS["obfine1s"]`，逐小时拉 R2 流式处理，月度文件
`ob_v8_{SYMBOL}_1s_{YYYY-MM}.parquet` → `byh850515/ob-fine-1s`，seeding 失败拒绝发布；
`MONTHS=YYYY-MM,YYYY-MM` 可单 kernel 顺序跑多月并逐月增量发布，复用 staging 避免重复下载）。
R2 原始小时文件覆盖 2025-07~2026-12（`binance_futures/BTCUSDT`）；与 1m `ob-dataset-vol8`
对齐的目标窗口为 2025-07~2026-11（18 个月）。
2026-12-25 12 小时 smoke 通过：0 fallback、~14.7s/小时（重建 ~12s、band+agg ~2s）、
缺秒 0、10.2MB/12h。首月 2026-09 BTCUSDT futures 已发布到 `byh850515/ob-fine-1s`：
`ob_v8_BTCUSDT_1s_2026-09.parquet`（2,592,001 行 × 91 列、612.8MB，720/720 小时、0 fallback、
缺秒 3,340、耗时 ~4.06h）。
2026-12-25 实测小时级 2 进程并行（`WORKERS=2` + `POLARS_MAX_THREADS=2`）：12h smoke 与串行
一致（43,201 行 × 91 列、0 fallback、0 缺秒、10.2MB），但耗时 280s vs 串行约 176s——
Kaggle CPU 配额下 polars 已吃满核，多进程只增加 warmup 与 chunk 落盘开销，生产默认 `WORKERS=1`。
2026-12-26 改为多 kernel 并行（每账号最多 5 个并发 batch CPU kernel，每个 4 核/30GB）：
`obfine1sb1..b8` 纯构建不同月份（`PUBLISH=0`），最后由 `obfine1spub` 用逗号分隔的
`RECOVER_FROM` 汇总各 kernel output 的月度 parquet 一次性 `datasets version`，避免竞态。
首批 5 个并行 kernel（10 个月：2025-07~2026-02、2026-10~11）全部 AUDIT OK、0 fallback、
0 缺小时，墙钟约 7.4h（串行需 ~37h）；第二批 3 个 kernel 补 2026-03~08，全部 AUDIT OK。
17 个月（2025-07~2026-11）已构建完毕，经 `obfine1spub` 统一发布到 `byh850515/ob-fine-1s`。
源端 R2 缺口（以 `ob_missing=1` 保留在连续 1s 网格上）：2026-03 缺 33 小时/13,132 秒、
2026-04 缺 168 小时/581,793 秒、2026-05 缺 0 小时但 157,300 秒；其余月份缺秒 1.4k~13k。
注意：Kaggle bootstrap 用 `importlib.import_module(entry).main()` 调用入口，多月循环必须在
`main()` 内，写在 `if __name__ == "__main__"` 里不会执行。

2026-12-27 独立校验（`ob_fine_validate.py` / `PROJECTS["obfine1sval"]`）发现并修复整小时边界
覆盖 bug：R2 每小时文件在整点前约 100ms 带一条**限深初始快照**，落在上一小时最后一秒的桶里
（`bucket=H-1000, close_time=H`）；月度 `unique(close_time, keep="last")` 让下一小时的快照行
覆盖了上一小时末尾的真实盘口，导致 ~715/720 整小时边界的 `ob_q_bid/ob_n_bid` 严重偏小
（如 2026-09-01 01:00 的 `n_bid` 应为 1589，旧产物只有 15）。修复：`process_hour` 新增
`hour_start_ms`，丢弃 `bucket < hour_start_ms` 的越界桶，`ob_fine_run.py` 三处调用均传入。
同一原始小时文件对照确认修复后与 1m `ob-dataset-vol8` 一致，回归测试见
`features/test_ob_fine.py::test_process_hour_drops_leading_snapshot_of_previous_second`。
考虑到只影响约 0.027% 行，历史 17 个月**没有重跑 R2**，而是用 `ob_fine_patch.py`
（`PROJECTS["obfine1spatch"]`，6.4 分钟完成）从 1m `ob-dataset-vol8` 同 `close_time`
补正整分钟/整小时边界行的 60 个 L1 非 sigma 列，并统一发布覆盖 `byh850515/ob-fine-1s`；
sigma 派生列与 L2 滚动列保持原样。重跑 `obfine1sval` 全量校验：17 个月
`core_pairs=4,459,614, core_bad=0, errors=0, derived_bad=0`（仅 3 处源端缺口 warning）。

## 3. 半衰期约束（写进元信息并由读取端强校验）

- 订单簿信息几十秒即衰减：**1s / 10s 级盘口只服务 H=3/5，禁止进入 15m / 30m / 日线模型**。
- `quant_core.data.load_standard(..., horizon_min=H)` 在 `H > spec.max_horizon_min` 时直接抛
  `ValueError`，避免误用；1s 现货 K 线属 L1 原始序列，不受此限。
- 已有 10s 盘口实验（2026-12-03，AUC 0.5142 vs 1m 快照 0.5175，负结论）与此一致：
  加密快照不是提升长周期的方向，新增细粒度数据只服务于超短 horizon 的严格验证。

## 4. 消费端用法

```python
from quant_core.data import load_standard, get_spec, assert_horizon

# 1m K 线（沿用 vision-base，年度文件）
k = load_standard("L1", "kline", "1m", "BTCUSDT", periods=[2025, 2026])

# 1s 现货（自动走 Kaggle Dataset，按季/年下载）
s = load_standard("L1", "kline", "1s", "BTCUSDT", periods=["2026"])

# 10s 盘口特征：显式声明 horizon，超 5min 会直接拒绝
spec = get_spec("L2", "lob", "10s")
assert_horizon(spec, 3)
f = load_standard("L2", "lob", "10s", "BTCUSDT",
                  periods=["2026-11"], horizon_min=3)
```

`QUANT_CACHE_DIR` 可覆盖本地缓存根目录；未设置时复用 `bn_hisdata/data/vision`
（与既有 `quant/_data_cache/vision/` 缓存收敛保持一致）。

## 5. 与 PF 链上数据的关系

PF 链上成交不是币安 L0/L1/L2 体系，独立发布在 `bailiang0369/pf-chain-data`：
自 Phase 2 起固定 tag `pf-chain-v1` 下按月文件 `pf_chain_{YYYY-MM}.parquet` +
`meta_{YYYY-MM}.json` 覆盖更新（跨月冻结），历史 `data-YYYY-MM-DD` tag 只读保留。
详见 `pfdata/daily.py` 与 `pfdata/release_index.py`（本仓库；2026-12-28 由 `bn_bt/pfchain/` 迁入）。
