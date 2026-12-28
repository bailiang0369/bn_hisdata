# L0 / L1 / L2 数据规范（资产 × 粒度 × 层）

> 2026-12-24 建立（Phase 2），2026-12-28 更新。与 `quant/kaggle_tools/quant_core/data/spec.py` 同步，
> 下游统一通过 `quant_core.data.load_standard()` / `load_raw()` 读取，不关心载体。
> 已有产物的 schema、覆盖范围、获取命令与踩坑见 [`DATA_ACCESS.md`](DATA_ACCESS.md)。

## 1. 分层与命名

| 层 | 定义 | 命名 | 时间列 | 更新语义 |
|---|---|---|---|---|
| `L0 raw` | 不可变原始下载：Vision 日/月 zip、1s 逐笔、L2 depth diff、PF 链上日志 | 按数据源 × 年月，只留 `_data_cache/raw/` 或 Kaggle Dataset，**不进 Git** | 源端原始 | 只追加 |
| `L1 normalized` | 统一 schema 的标准化 parquet（OHLC、主动买卖量、成交笔数） | `{SYMBOL}_{gran}_{market}_{YYYY}.parquet` | `close_time`（Int64 ms UTC 右闭） | **当年覆盖、跨年冻结** |
| `L2 features` | 衍生特征集（vol8 盘口 185 列等） | `{FEATSET}_{SYMBOL}_{gran}_{YYYY-MM}.parquet` + 全窗口合并文件 | `close_time`（同 L1，可直接 join） | 当月覆盖、跨月冻结 |

- 1m 现有资产名 `{SYMBOL}_1m_klines_{YYYY}.parquet`、`ob_{SYMBOL}_{YYYY-MM}.parquet`
  保持兼容，不重命名（见 `DATA_ACCESS.md` §3.1 / §3.3）。
- 1s 现货：`{SYMBOL}_1s_spot_{YYYY}.parquet`（**只有现货有 1s K 线**，合约 `futures/um/.../1s` 实测 404）。
- 细粒度 LOB：`{FEATSET}_{SYMBOL}_{1s}_{YYYY-MM}.parquet`（`FEATSET` 默认 `ob_v8`），
  分箱口径与 1m vol8 一致；当前已发布 1s 版，10s 规格预留。
- PF 链上成交不是币安 L0/L1/L2 体系，独立发布在 `bailiang0369/pf-chain-data`，见 §5。

## 2. 载体选择（按单资产年体量）

| 年体量 | 载体 | 原因 |
|---|---|---|
| **≤ 100 MiB/年** | GitHub Release（公开仓 `bailiang0369/bn_hisdata`） | 单文件小、免 token 直链、版本与 tag 一一对应 |
| **> 100 MiB/年** | **Kaggle Dataset** | 1s 现货约 0.9 GB/年；细 LOB 约 0.6 GB/月，超 GitHub Release 单资产 2GB 上限 |

## 3. 当前规格表（`quant_core.data.spec_table()`）

| layer | kind | gran | market | 载体 | source | 时间列 | 半衰期 / horizon 上限 | 当前发布状态 |
|---|---|---|---|---|---|---|---|---|
| L1 | kline | 1m | um+spot | GitHub Release | `vision-base` | `close_time` | 无 | 14 文件，2020-01 ~ 2026-12-27（每日自动更新） |
| L1 | kline | 1s | spot | Kaggle Dataset | `byh850515/vision-1s-spot` | `close_time` | 无（L1 原始序列不限制） | 20 文件，2017-08-17 ~ 2026-12-27 |
| L2 | lob | 1m | futures+spot | GitHub Release | `ob-dataset-vol8` | `close_time` | 无 | 19 文件，2025-07 ~ 2026-12 |
| L2 | lob | 10s | futures+spot | Kaggle Dataset | `byh850515/ob-fine-10s` | `close_time` | 30s / **H ≤ 5min** | **规格预留，尚未发布** |
| L2 | lob | 1s | futures+spot | Kaggle Dataset | `byh850515/ob-fine-1s` | `close_time` | 10s / **H ≤ 5min** | 18 文件，2025-07 ~ 2026-12 |

> 注：`ob-fine-1s` 实际只发布 `binance_futures` BTCUSDT 的 futures 块（91 列 = `close_time` + 90 `ob_*`），
> 公式与 1m `ob-dataset-vol8` futures 块同义，列名前缀从 `ob_f_` 换成裸 `ob_`。

### 3.1 已落地状态

**1s 现货 K 线**：管线 `binance_vision/pipeline_1s.py`（Vision spot 1s 日/月 zip → 8 列 L1
标准化年度 parquet → `byh850515/vision-1s-spot`），Kaggle 入口 `pipeline_1s_run.py`
（`PROJECTS["vision1s"]`，slug `byh850515/vision-spot-1s-klines-l1`，`repos="bn_hisdata"`）。
单日冒烟实测 `BTCUSDT 2026-12-20`：86,400 行、`close_time` 严格 1000ms 递增，与 1m
`vision-base` 的右闭语义一致。2017-08-17~2026-12-27 已全量发布（BTCUSDT/ETHUSDT 各 10 个年度
parquet，共 20 个文件、6.84 GB；2024 起逐年行数 = 天数 × 86,400，2020~2023 因源端零星维护缺口
分别少 0.24%~0.52%；2026 文件覆盖 361 天到 12-27）。增量更新流程：先列线上 Dataset 文件 →
逐个 `-f` 下载 staging → 合并 UTC 昨天 → 整包 `datasets version`；seeding 未全部成功拒绝发布。

**1s 细粒度盘口特征**：`features/ob_fine.py`（1s sparse 重建 → ±band+mid → 30 分钟 1s 对数收益
std 的 sigma → vol8 分箱 → `l1_from_bin_agg` → 月度连续 1s reindex → L2）+ 顶层入口
`ob_fine_run.py`（`PROJECTS["obfine1s"]`，逐小时拉 R2 流式处理，月度文件
`ob_v8_{SYMBOL}_1s_{YYYY-MM}.parquet` → `byh850515/ob-fine-1s`，seeding 失败拒绝发布）。
18 个月（2025-07 ~ 2026-12）已构建并统一发布：每月 233–268 万行级、91 列、473–640 MB，合计 11.02 GB；
源端缺口以 `ob_missing=1` 保留在连续 1s 网格上（2026-03 缺 33 小时/13,132 秒、2026-04 缺
168 小时/581,793 秒、2026-05 缺 157,300 秒，其余月份缺秒 1.4k~13k）。
整小时边界覆盖 bug 已修复（`process_hour` 增加 `hour_start_ms` 剔除下一小时文件整点前的限深
初始快照），历史 17 个月用 `ob_fine_patch.py` 从 1m `ob-dataset-vol8` 同 `close_time` 补正
60 个 L1 非 sigma 列并覆盖发布；`ob_fine_validate.py` 全量校验 17 个月
`core_pairs=4,459,614, core_bad=0, errors=0, derived_bad=0`（仅 3 处源端缺口 warning）。
生产走多 kernel 并行（`obfine1sb1..b8` 纯构建 + `obfine1spub` 用 `RECOVER_FROM` 汇总发布）。

## 4. 半衰期约束（写进元信息并由读取端强校验）

- 订单簿信息几十秒即衰减：**1s / 10s 级盘口只服务 H=3/5，禁止进入 15m / 30m / 日线模型**。
- `quant_core.data.load_standard(..., horizon_min=H)` 在 `H > spec.max_horizon_min` 时直接抛
  `ValueError`，避免误用；1s 现货 K 线属 L1 原始序列，不受此限。
- 已有 10s 盘口实验（2026-12-03，AUC 0.5142 vs 1m 快照 0.5175，负结论）与此一致：
  加密快照不是提升长周期的方向，新增细粒度数据只服务于超短 horizon 的严格验证。

## 5. 与 PF 链上数据的关系

PF 链上成交不是币安 L0/L1/L2 体系，独立发布在 `bailiang0369/pf-chain-data`：
固定 tag `pf-chain-v1` 下按月文件 `pf_chain_{YYYY-MM}.parquet` + `meta_{YYYY-MM}.json`
覆盖更新（跨月冻结），历史 `data-YYYY-MM-DD` tag 只读保留；当前已覆盖
`2026-10-01` ~ `2026-12-27`（2026-12 为月度文件 27 天、49,905,003 行；10-01~12-12 另有每日 tag）。
抓取/发布/切片代码在**本仓库** `pfdata/`（2026-12-28 由 `bn_bt/pfchain/` 迁入）：
`pfdata/daily.py`、`pfdata/seed_month.py`、`pfdata/release_index.py`；消费端统一用
`pfdata.release_index.prepare_day_assets()` 自动兼容月度与每日 tag。schema 与取数见
[`DATA_ACCESS.md`](DATA_ACCESS.md) §3.7。

15m 版本另发布在独立 tag `pf-chain-15m-v1`（同合约、同 11 列 schema，`window` 为 15m 对齐秒，
`PF_WINDOW_MIN=15` 生成），覆盖同样 `2026-10-01` ~ `2026-12-27`（88 天、15,485,093 行、
420.9 MB）；消费端设 `PF_TAG=pf-chain-15m-v1` 即可复用 `prepare_day_assets()`。详见
[`DATA_ACCESS.md`](DATA_ACCESS.md) §3.8。

## 6. 消费端用法

```python
from quant_core.data import load_standard, get_spec, assert_horizon

# 1m K 线（沿用 vision-base，年度文件）
k = load_standard("L1", "kline", "1m", "BTCUSDT", periods=[2025, 2026])

# 1s 现货（自动走 Kaggle Dataset，按年单文件下载）
s = load_standard("L1", "kline", "1s", "BTCUSDT", periods=["2026"])

# 1m 订单簿特征
ob = load_standard("L2", "lob", "1m", "BTCUSDT", periods=["2026-12"])

# 1s 盘口特征：显式声明 horizon，超 5min 会直接拒绝
spec = get_spec("L2", "lob", "1s")
assert_horizon(spec, 3)
f = load_standard("L2", "lob", "1s", "BTCUSDT",
                  periods=["2026-12"], horizon_min=3)
```

- `QUANT_CACHE_DIR` 可覆盖本地缓存根目录；未设置时按常见布局查找，最后回退 `./data/vision`。
- `load_standard(..., periods=None)` 默认只取当前年（year 类）或最近 1 个月（month 类），
  避免无边界下载全量 1s / 细 LOB 数据；建议始终显式传 `periods`。
- `load_standard` 对 `L2 lob 10s` 会找 `ob_v8_{SYMBOL}_10s_{YYYY-MM}.parquet`，但该 Dataset
  尚未发布；当前只有 1s 版 `ob-fine-1s`。
