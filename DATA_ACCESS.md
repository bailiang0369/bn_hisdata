# bn_hisdata 数据获取指南

> 2026-12-28 重写。本文是**取数总入口**：每种数据是什么、覆盖到哪、放在哪个载体、
> 文件叫什么、schema 怎么读、用什么命令拉。下游项目直接取发布资产，**不要 clone 本仓库重跑管线**。
> 分层/命名/载体/半衰期规范见 [`DATA_SPEC.md`](DATA_SPEC.md)；K 线每日更新状态见 [`DATA_STATUS.md`](DATA_STATUS.md)。

## 0. 快速选择：我要什么数据？

| 需求 | 数据集 | 载体 | 主键 | 获取方式 |
|---|---|---|---|---|
| 1m K 线（合约+现货，BTC/ETH，2020 至今） | `vision-base` | GitHub Release | `close_time` | `tools/fetch_release.py` / `load_standard` |
| 1s 现货 K 线（BTC/ETH，2017-08 起） | `byh850515/vision-1s-spot` | Kaggle Dataset | `close_time` | `kaggle datasets download -f` / `load_standard` |
| 1m 订单簿特征（185 列，BTCUSDT） | `ob-dataset-vol8` | GitHub Release | `close_time` | `tools/fetch_release.py` / `load_standard` |
| 1s 订单簿特征（91 列，BTCUSDT 合约） | `byh850515/ob-fine-1s` | Kaggle Dataset | `close_time` | `kaggle datasets download -f` / `load_standard` |
| 原始窄带盘口分钟快照（自己算特征） | `data-merged` | GitHub Release | `bucket` | `tools/fetch_release.py` |
| 订单簿 L1 截面中间态 | `ob-features-vol8` | GitHub Release | `close_time` | `tools/fetch_release.py` |
| 重建中间态（重跑管线/排障） | `data-YYYY-MM` | GitHub Release | — | `tools/fetch_release.py` |
| 历史固定 bps 盘口特征（旧，仅兼容） | `ob-features` | GitHub Release | `close_time` | `tools/fetch_release.py` |
| Predict.fun 5m 链上成交（回测实际价格） | `pf-chain-data` | GitHub Release（独立仓） | `ts` / `window` | `gh release download` / `pfdata.release_index` |

---

## 1. 通用约定

- 所有时间戳都是 **UTC**，类型 **Int64 毫秒 epoch**（不是 datetime、不是秒）；PF 链上数据的
  `window` 是 UTC 秒（5m 对齐），`ts` 是毫秒。
- 所有产物**按时间升序**写盘，lazy scan 的下推和 `join_asof` 都依赖这一点。
- 主键列（`close_time` / `bucket` / `ts`）**去重后再用**；个别表存在完全重复行或边界重叠，见各节。
- 仓库内 `**/data/` 被 gitignore，产物**只走 Release / Kaggle Dataset**，不在 git 里。
- **载体规则**：单资产年体量 ≤100 MiB 走 GitHub Release（免 token 直链）；
  >100 MiB/年走 Kaggle Dataset（如 1s 现货 ~0.9GB/年、1s LOB ~0.6GB/月）。
- **公开资产**：GitHub Release 直链无需 token；匿名 GitHub API 限流 60 次/小时，设 `GH_TOKEN`
  可提高。Kaggle Dataset 下载需要本机已配置 Kaggle API 凭据（`~/.kaggle/kaggle.json` 或
  `KAGGLE_USERNAME` / `KAGGLE_KEY`），或使用 `quant_core.data` 的 `kagglehub` 路径。
- 所有 Release 资产都标了 **prerelease**，不影响直链下载；`gh release download` 需用 `--pattern`
  指定资产名。

---

## 2. 数据总表（截至 2026-12-28）

| 数据 | 内容 / 粒度 | 覆盖范围 | 文件与体量 | 载体 / 位置 | 更新方式 |
|---|---|---|---|---|---|
| `vision-base` | 1m K 线（um+spot 合并，15 列），BTCUSDT/ETHUSDT | `2020-01-01` ~ `2026-12-27`（以 `DATA_STATUS.md` 为准） | 14 个年度 parquet，22–28 MB/个，合计 ~352 MB | GitHub Release `bn_hisdata` | **每日自动**（GitHub Actions，UTC 06:17） |
| `vision-1s-spot` | 1s 现货 K 线（8 列），BTCUSDT/ETHUSDT | `2017-08-17` ~ `2026-12-27` | 20 个年度 parquet，合计 6.84 GB | Kaggle Dataset `byh850515/vision-1s-spot` | 手动/按需（`PROJECTS["vision1s"]`） |
| `ob-dataset-vol8` | 1m 订单簿特征（185 列），BTCUSDT | `2025-07` ~ `2026-12`（18 个月） | 19 个文件：全窗口 `ob_BTCUSDT.parquet` 448.3 MB + 18 个月度（16–26 MB/个），合计 ~900 MB | GitHub Release `bn_hisdata` | 手动/月度（`run_features.py`） |
| `ob-fine-1s` | 1s 订单簿特征（91 列），BTCUSDT 合约 | `2025-07` ~ `2026-12`（18 个月） | 18 个月度 parquet，473–640 MB/个，合计 11.02 GB | Kaggle Dataset `byh850515/ob-fine-1s` | 手动/多 kernel 并行（`obfine1s*`） |
| `data-merged` | 原始窄带盘口分钟快照（band 长表 + mid 每分钟一行），futures/spot | `2025-07` ~ `2026-12`（18 个月） | 72 个 parquet（2 市场 × 2 类型 × 18 月），合计 ~11.42 GB | GitHub Release `bn_hisdata` | 手动/月度（`merge_run.py`） |
| `ob-features-vol8` | 订单簿 L1 截面中间态，futures/spot | `2025-07` ~ `2026-12`（18 个月） | 36 个 parquet，合计 ~273 MB | GitHub Release `bn_hisdata` | 手动/月度（`run_features.py`） |
| `data-YYYY-MM` | 订单簿重建中间态（每日 band+mid zip） | `2025-07` ~ `2026-12`（18 个月；12-20 源端缺失） | 每月 28–31 个 zip，合计 ~11.58 GB | GitHub Release `bn_hisdata` | 手动/批量（`run_orderbook.py`） |
| `ob-features` | **历史**固定 bps 分箱 L1 截面（`b0..b4`） | `2025-07` ~ `2026-10`（16 个月） | 32 个 parquet，合计 ~245 MB | GitHub Release `bn_hisdata` | 已冻结；与 vol8 不可混用 |
| `pf-chain-data` | PF 5m BTC Up/Down 链上 `OrderFilled` 逐笔成交 + 元数据 | `2026-10-01` ~ `2026-12-27` | 月度 `pf_chain_2026-12.parquet` 1,270.2 MB（49,905,003 行，27 天）+ `meta_2026-12.json`；历史每日 tag 10-01~12-12（73 天，19–45 MB/天） | GitHub Release `bailiang0369/pf-chain-data` | 手动/按需（`PROJECTS["pfchain"]`） |
| `pf-chain-15m-v1` | PF 15m BTC Up/Down 链上成交（同 11 列） | `2026-10-01` ~ `2026-12-27` | 3 个月度 parquet，420.9 MB / 15,485,093 行 | GitHub Release `bailiang0369/pf-chain-data` | 手动/按需（`PROJECTS["pfchain15m*"]`） |

说明：
- `ob-dataset-vol8` / `ob-fine-1s` 的 1m/1s 窗口对齐（`2025-07` ~ `2026-12`）；订单簿链路目前是
  **手动/月度重建**，不是每日自动更新。
- 历史 `merged-features`（订单簿 + K 线合并宽表）已退役，不再发布；新项目用
  `vision-base` + `ob-dataset-vol8` 自己 join（见 §6）。
- `data-merged` 资产名里市场前缀是 `binance_futures` / `binance_spot`，例如
  `binance_futures_minute_band_2026-10.parquet`。

资产直链模板（公开，无需 token）：

```
https://github.com/bailiang0369/bn_hisdata/releases/download/<tag>/<asset>
https://github.com/bailiang0369/pf-chain-data/releases/download/<tag>/<asset>
```

例：

```
https://github.com/bailiang0369/bn_hisdata/releases/download/vision-base/BTCUSDT_1m_klines_2026.parquet
https://github.com/bailiang0369/bn_hisdata/releases/download/ob-dataset-vol8/ob_BTCUSDT_2026-12.parquet
https://github.com/bailiang0369/bn_hisdata/releases/download/data-merged/binance_futures_minute_band_mid_2026-12.parquet
https://github.com/bailiang0369/pf-chain-data/releases/download/pf-chain-v1/pf_chain_2026-12.parquet
```

---

## 3. 每种数据怎么取

### 3.1 `vision-base`：1m K 线（合约 + 现货，15 列）

**覆盖**：BTCUSDT / ETHUSDT，`2020-01-01` ~ 最新（每日自动更新，当前 `2026-12-27`）。
按自然年一个文件 `{SYMBOL}_1m_klines_{YYYY}.parquet`；**当年文件持续增长，跨年后冻结**。

**获取**

```bash
# 全部年份（某标的，约 7 个文件）
python tools/fetch_release.py --tag vision-base --pattern 'BTCUSDT_*' --dest ./data/vision

# 只要一年（接新项目先拉这个做最小验证）
python tools/fetch_release.py --tag vision-base \
    --pattern 'BTCUSDT_1m_klines_2025.parquet' --dest ./data/vision

# 先看有什么
python tools/fetch_release.py --tag vision-base --list
```

```python
# 统一读取（quant_core.data，自动下载 + 去重 + 排序）
from quant_core.data import load_standard, load_raw
k = load_standard("L1", "kline", "1m", "BTCUSDT", periods=[2025, 2026])
# 或者一次拉全历史（2020 起所有年份）
k_all = load_raw("BTCUSDT", kline_from=2020, gran="1m")
```

**Schema（15 列）**

| 列 | 类型 | 说明 |
|---|---|---|
| `close_time` | Int64 | **主键**。该分钟 K 线的结束时刻（右闭，见 §4） |
| `open` `high` `low` `close` | Float32 | 合约（um）1m K 线 |
| `um_buy_vol` `um_sell_vol` | Float32 | 合约主动买/卖量（`sell_vol = volume - taker_buy_volume`，全精度相减后再降 f32） |
| `um_count` | Int64 | 合约成交笔数 |
| `spot_open` `spot_high` `spot_low` `spot_close` | Float32 | 现货 1m K 线 OHLC |
| `spot_buy_vol` `spot_sell_vol` | Float32 | 现货主动买/卖量 |
| `spot_count` | Int64 | 现货成交笔数 |

**注意**
- 没有 `open_time`；要按 bar 起点索引自己 `close_time - 60000`。
- 没有 `basis`、没有 metrics 5 列（2026-11 删除）：`basis` 用 `close`/`spot_close` 现算，
  taker 比用 `um_buy_vol/um_sell_vol` 现算。
- 这是 **base** 表，不含 aggTrades 微观结构列（`um_agg_*`/`spot_agg_*`/`rv_dominance` 共 20 列）；
  aggTrades 经实测后决定不做（IC 随窗口缩短单调变弱，见仓库历史记录）。
- 已知源端缺口：`2026-10-28` 合约侧日度文件在 data.binance.vision 缺失（整天无 15 列行）；
  少数交易所停摆日只有 1085–1439 根（如 `2020-02-19` 1085 根）。逐日明细看 `DATA_STATUS.md`。

### 3.2 `vision-1s-spot`：1s 现货 K 线（8 列）

**覆盖**：BTCUSDT / ETHUSDT，`2017-08-17` ~ `2026-12-27`。按自然年一个文件
`{SYMBOL}_1s_spot_{YYYY}.parquet`；2024 起逐年行数 = 天数 × 86,400，2020–2023 因源端零星
维护缺口分别少 0.24%–0.52%。**只有现货有 1s K 线**（合约 `futures/um/.../1s/` 实测 404）。

**获取**（Kaggle Dataset，**只拉需要的那一年**，不要整包下载 6.84 GB）

```bash
kaggle datasets download -d byh850515/vision-1s-spot \
    -f BTCUSDT_1s_spot_2026.parquet -p ./data/vision1s --unzip

# 先看有哪些文件
kaggle datasets files byh850515/vision-1s-spot
```

```python
from quant_core.data import load_standard
s = load_standard("L1", "kline", "1s", "BTCUSDT", periods=["2026"])
# 底层按单文件下载：kagglehub dataset_download(path=...) 或 kaggle CLI -f
```

**Schema（8 列）**

| 列 | 类型 | 说明 |
|---|---|---|
| `close_time` | Int64 | **主键**。1s bar 结束时刻 +1ms（右闭 = 下一秒起点），UTC ms |
| `open` `high` `low` `close` | Float32 | 现货 1s OHLC |
| `buy_vol` `sell_vol` | Float32 | 主动买/卖量 |
| `count` | Int32 | 成交笔数 |

**注意**
- 2017 年文件从 `2017-08-17` 开始（源站起点）；2026 文件覆盖到 `2026-12-27`（361 天，
  31,190,400 行），之后需手动跑增量更新（`PROJECTS["vision1s"]`）。
- 1s 是 L1 原始序列，**不设 horizon 限制**（半衰期约束只作用于细粒度盘口 L2）。
- 2024 起逐年完整；若做长历史严格连续回测，先自行检查 `close_time` 缺口。

### 3.3 `ob-dataset-vol8`：1m 订单簿特征（185 列）

**覆盖**：BTCUSDT，`2025-07` ~ `2026-12`（18 个月）。主键 `close_time`，与 `vision-base`
**同键同语义，直接 `join(on="close_time")`**，不需要减 60000。

**获取**

```bash
# 全窗口单文件（推荐，448.3 MB，约 78.0 万行）
python tools/fetch_release.py --tag ob-dataset-vol8 \
    --pattern 'ob_BTCUSDT.parquet' --dest ./data/ob

# 只要一个月（16–26 MB）
python tools/fetch_release.py --tag ob-dataset-vol8 \
    --pattern 'ob_BTCUSDT_2026-12.parquet' --dest ./data/ob

python tools/fetch_release.py --tag ob-dataset-vol8 --list
```

```python
from quant_core.data import load_standard
ob = load_standard("L2", "lob", "1m", "BTCUSDT", periods=["2026-12"])
```

**列构成**：`1 + 90 + 90 + 4 = 185`——`close_time` + futures 块（前缀 `ob_f_`）+ spot 块
（前缀 `ob_s_`）+ 跨市场 4 列（`ob_basis_bps` / `ob_depth_ratio_f_s` / `ob_spread_ratio_f_s` /
`ob_lead_f_s_bps`）。两块完全对称，下表把前缀写成 `{p}`：

| 组 | 列 | 数量 |
|---|---|---|
| 中间价 | `{p}mid` | 1 |
| 深度分箱量 | `{p}q_{bid,ask}_v0..v4` | 10 |
| 深度分箱档数 | `{p}n_{bid,ask}_v0..v4` | 10 |
| 分箱 VWAP（相对 mid，bps） | `{p}vwap_{bid,ask}_v0..v4_bps` | 10 |
| 波动尺度 | `{p}sigma_bps`（过去 30 分钟 1m 收益标准差） | 1 |
| 价差 | `{p}spread_bps` | 1 |
| 侧总量 | `{p}q_bid` `{p}q_ask` `{p}n_bid` `{p}n_ask` | 4 |
| 最大单档 | `{p}qmax_{bid,ask}` `{p}qmax_dist_bps_{bid,ask}` | 4 |
| 不平衡 | `{p}obi_total` `{p}obi_v0` `{p}obi_near` `{p}obi_far` `{p}obi_tilt` | 5 |
| 加权中价 | `{p}wmid_bps` | 1 |
| 冲击 | `{p}impact_{bid,ask}_bps_per_btc` `{p}impact_imb` | 3 |
| 深度形态 | `{p}depth_conc_{bid,ask}` `{p}levels_ratio` `{p}qmean_{bid,ask}` `{p}hhi_{bid,ask}` `{p}qmax_ratio_{bid,ask}` `{p}qcv_{bid,ask}` | 11 |
| 缺分钟标记 | `{p}missing`（1=该分钟源端无盘口，`{p}*` 全 null） | 1 |
| 收益 | `{p}ret_1m_bps` | 1 |
| 一阶差分 | `{p}dobi_1m` `{p}dobi_5m` `{p}ddepth_bid_1m` `{p}ddepth_ask_1m` `{p}ddepth_bid_5m` `{p}dwmid_1m` `{p}dspread_1m` | 7 |
| 5m / 15m 滚动 | `{p}rv_{5m,15m}_bps`、`{p}obi_mean/std_{5m,15m}`、`{p}spread_mean/std_{5m,15m}`、`{p}impact_mean_{5m,15m}` | 12 |
| 滚动 z-score | `{p}obi_z_5m` `{p}obi_z_15m` `{p}spread_z_15m` | 3 |
| 波动自适应 | `{p}vol_med_7d_bps` `{p}vol_med_60m_bps` `{p}vol_ratio` `{p}vol_bucket` `{p}ret_vol_norm` | 5 |
| 跨市场 | `ob_basis_bps` `ob_depth_ratio_f_s` `ob_spread_ratio_f_s` `ob_lead_f_s_bps` | 4 |

**注意**
- 分箱口径是 **vol8**：`|px−mid|/mid / σ_t` 落在 `[1,2,4,8]σ` 的哪一段（`v0..v4`），跨交易所、
  跨波动时段可比。
- 单位：距离 bps，量 BTC；`close_time` Int64，`{p}mid` f64，其余 f32/f64 混排（按列名取值）。
- 缺分钟不补数：reindex 到连续分钟网格后 `{p}mid=null`、`{p}missing=1`，滚动按日历时间滑过缺口。
- `ob_*` 在 `close_time=t` 表示第 t 根 bar 收盘瞬间的盘口，预测 t+1 及以后无前视；
  不要用它解释同一根 bar 的收益（内生）。
- 本表**不含 K 线**；跨域特征（`atk_*` / `ob_amp_obi_*`）用 `features/ob_kline_cross.py` 显式 join K 线。
- 公式级口径见 [`features/docs/feature_spec.md`](features/docs/feature_spec.md)。

### 3.4 `ob-fine-1s`：1s 订单簿特征（91 列）

**覆盖**：BTCUSDT 合约（`binance_futures`），`2025-07` ~ `2026-12`（18 个月）。
月度文件 `ob_v8_BTCUSDT_1s_{YYYY-MM}.parquet`，每月约 233–268 万行（连续 1s 网格），
473–640 MB/个，合计 11.02 GB。

**获取**（Kaggle Dataset，按月单文件下载，单月约 600 MB）

```bash
kaggle datasets download -d byh850515/ob-fine-1s \
    -f ob_v8_BTCUSDT_1s_2026-12.parquet -p ./data/ob1s --unzip

kaggle datasets files byh850515/ob-fine-1s
```

```python
from quant_core.data import load_standard, get_spec, assert_horizon
# 细粒度盘口必须显式给 horizon_min；>5 会直接抛 ValueError
spec = get_spec("L2", "lob", "1s")
assert_horizon(spec, 3)          # OK；传 15 会拒绝
f = load_standard("L2", "lob", "1s", "BTCUSDT",
                  periods=["2026-12"], horizon_min=3)
```

**Schema（91 列）**：`close_time` + 90 个 `ob_*` 特征列。列名/公式与 1m `ob-dataset-vol8` 的
**futures 块同义**（1m 里带 `ob_f_` 前缀，1s 表里是裸 `ob_`，例如 `ob_mid`、`ob_q_bid`、
`ob_n_bid`、`ob_spread_bps`、`ob_obi_total`、`ob_sigma_bps`、`ob_vol_bucket`、
`ob_ret_1m_bps`、`ob_dobi_1m`、`ob_rv_5m_bps` …），把网格从 60s 换成 1s：

- `close_time = bucket + 1000`（Int64 ms，右闭）：表示第 t 秒内最后一条消息之后、
  到 t+1000 不再有消息的盘口，即该秒**收盘瞬间**的状态。
- `sigma` = 过去 30 分钟 1s 对数收益 std（shift(1) 防前视）；vol8 分箱与 1m 共用实现。
- `_1m` / `_5m` 差分 = shift(60) / shift(300) 行；5m/15m 滚动按日历时间；
  vol bucket 的 7d/60m 中位数在分钟边界子序列上算后 `join_asof(backward)` 映射回秒。
- 连续 1s 网格：源端缺秒 `ob_mid=null` 且 `ob_missing=1`（不是删行）。2026-03/04/05 有较大
  源端缺口（2026-04 约缺 168 小时 / 581,793 秒，文件也明显更小），其余月份缺秒 1.4k–13k。
- 前 17 个月已做独立全量校验（`ob_fine_validate.py`）：`core_pairs=4,459,614, core_bad=0,
  errors=0, derived_bad=0`，仅 3 处源端缺口 warning；整分钟/整小时边界行已从 1m
  `ob-dataset-vol8` 同 `close_time` 补正 60 个 L1 非 sigma 列（`ob_fine_patch.py`）。
- **半衰期约束**：1s 盘口半衰期约 10s，只服务 H=3/5min，禁止进入 15m/30m/日线模型。

### 3.5 `data-merged`：原始窄带盘口分钟快照

**覆盖**：`binance_futures` / `binance_spot`，`2025-07` ~ `2026-12`（18 个月）。
每个市场每月两个文件：

- `{market}_minute_band_{YYYY-MM}.parquet`（长表：每分钟 × 每档，约 230 MB/月）
- `{market}_minute_band_mid_{YYYY-MM}.parquet`（每分钟一行，约 0.3 MB/月）

**获取**（只有在**自己重算盘口特征**时才需要；只要现成特征用 §3.3/§3.4）

```bash
python tools/fetch_release.py --tag data-merged \
    --pattern 'binance_futures_minute_band_mid_*.parquet' --dest ./data/ob

python tools/fetch_release.py --tag data-merged \
    --pattern 'binance_futures_minute_band_2026-12.parquet' --dest ./data/ob

python tools/fetch_release.py --tag data-merged --list
```

**Schema**

`*_minute_band_*.parquet`：

| 列 | 类型 | 说明 |
|---|---|---|
| `bucket` | Int64 | **主键**。分钟起点（UTC ms） |
| `side` | String | `bid` / `ask` |
| `px` | Float64 | 档位价（f64：现货 tick 0.01，f32 在 >131072 会合并相邻档） |
| `q` | Float32 | 该档挂单量（`q > 0` 才有意义） |
| `mid` | Float64 | 该分钟中间价，用于 band 过滤 |

`*_minute_band_mid_*.parquet`：

| 列 | 类型 | 说明 |
|---|---|---|
| `bucket` | Int64 | **主键**（分钟起点） |
| `best_bid` `best_ask` | Float64 | 买一/卖一价 |
| `mid` | Float64 | `(best_bid + best_ask) / 2` |
| `spread` | Float64 | `best_ask - best_bid` |

**注意**
- band 只保留 **mid ±0.3%** 内的档位；要更宽得重跑管线加 `--band`。
- `bucket` 语义是"**该分钟内最后一条消息之后**的盘口状态"，不是平均/起始状态。
- **mid 文件有重复行**：实测 `2025-07` futures 45,382 行 / 44,639 个去重 `bucket`（743 个 bucket
  各重复一次，两行内容完全相同）。join 前必须 `unique(subset="bucket", keep="last")`。
- **mid 文件偶有缺分钟**：`2025-07` 有 2 处 120s 间隔、`2025-08` 少 19 个 bucket；两月合并
  `inner join` 丢 21/89,279 ≈ 0.024% 分钟。
- 与 `vision-base` 对齐时 `bucket == close_time - 60_000`，详见 §4。

### 3.6 中间态数据集：`ob-features-vol8` / `data-YYYY-MM` / `ob-features`

这三个是生产中间态，**正常消费不需要**；只有重算特征、排障或兼容旧模型时才拉。

| 数据 | 内容 | 覆盖 | 获取 |
|---|---|---|---|
| `ob-features-vol8` | 订单簿 L1 截面（每交易所各自一份，36 个 parquet，~273 MB） | `2025-07` ~ `2026-12` | `python tools/fetch_release.py --tag ob-features-vol8 --pattern 'ob_features_binance_futures_2026-12.parquet' --dest ./data/l1` |
| `data-YYYY-MM` | 每日重建 zip（`{YYYY-MM-DD}.zip`，含当天 futures/spot band+mid），18 个 release，~11.58 GB | `2025-07` ~ `2026-12`（12-20 源端缺失） | `python tools/fetch_release.py --tag data-2026-12 --pattern '2026-12-27.zip' --dest ./data/raw` |
| `ob-features` | **历史**固定 bps 分箱（`b0..b4`）L1 截面，32 个 parquet，~245 MB | `2025-07` ~ `2026-10` | `python tools/fetch_release.py --tag ob-features --list` |

> 警告：`ob-features` 是旧固定 bps 口径，与 `ob-features-vol8` / `ob-dataset-vol8` **不可混用**。
> 无脑拉 `data-YYYY-MM` 会下载 11 GB 中间态；正常消费用 `ob-dataset-vol8` 或 `data-merged` 即可。

### 3.7 `pf-chain-data`：Predict.fun 5m 链上成交

独立发布仓 `bailiang0369/pf-chain-data`（不在 `bn_hisdata` Release 里，也不属于币安 L0/L1/L2）。
抓取的是 BNB Chain 上交易所合约的 `OrderFilled` 事件，只保留 `btc-updown-5m-*` 市场成交。

**覆盖**：`2026-10-01` ~ `2026-12-27`。

| 位置 | 资产 | 说明 |
|---|---|---|
| 固定 tag `pf-chain-v1` | `pf_chain_2026-12.parquet`（1,270.2 MB，49,905,003 行）+ `meta_2026-12.json`（~6 KB） | 月度文件，覆盖 `2026-12-01` ~ `2026-12-27`（27 天）；当月覆盖上传、跨月冻结 |
| 历史每日 tag `data-YYYY-MM-DD` | `pf_chain_{day}.parquet`（19–45 MB）+ `meta_{day}.json`（~0.2 MB） | `2026-10-01` ~ `2026-12-12`（73 天）只读保留 |
| `l2-2026-12-05-07` | `pf_l2_snapshots_120507.tar.gz`（6.4 MB） | 该 3 天的原始 L2 盘口快照（研究用，非标准成交表） |

**获取**

```bash
# 月度文件（2026-12 全部 27 天）
gh release download pf-chain-v1 -R bailiang0369/pf-chain-data \
    -p 'pf_chain_2026-12.parquet' -D ./data/pf
gh release download pf-chain-v1 -R bailiang0369/pf-chain-data \
    -p 'meta_2026-12.json' -D ./data/pf

# 某一天（2026-12-12 及之前有每日 tag）
gh release download data-2026-12-12 -R bailiang0369/pf-chain-data \
    -p 'pf_chain_2026-12-12.parquet' -D ./data/pf
```

**按日自动选源 + 切片**（`pfdata/release_index.py`，本仓库；消费脚本统一走它，兼容月度与每日 tag）

```python
import sys
from pathlib import Path
import requests

sys.path.insert(0, "bn_hisdata")          # 或把 bn_hisdata 加到 PYTHONPATH
from pfdata.release_index import prepare_day_assets

REPO = "bailiang0369/pf-chain-data"
H = {"Accept": "application/vnd.github+json", "User-Agent": "pf-chain"}
rels = []
for pg in (1, 2, 3):
    r = requests.get(f"https://api.github.com/repos/{REPO}/releases",
                     params={"per_page": 100, "page": pg}, headers=H, timeout=60)
    r.raise_for_status()
    arr = r.json()
    if not arr:
        break
    rels += arr

def dl(url, dest):
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and dest.stat().st_size > 0:
        return dest
    with requests.get(url, headers={"User-Agent": "pf-chain"}, stream=True, timeout=600) as r:
        r.raise_for_status()
        tmp = dest.with_suffix(dest.suffix + ".part")
        with open(tmp, "wb") as f:
            for ch in r.iter_content(1 << 20):
                f.write(ch)
        tmp.replace(dest)
    return dest

assets = prepare_day_assets(rels, ["2026-11-30", "2026-12-27"], Path("./data/pf"), dl)
# assets[day] = {"parquet": Path(.../pf_chain_{day}.parquet), "meta": Path(.../meta_{day}.json)}
```

**Schema（11 列）**

| 列 | 类型 | 说明 |
|---|---|---|
| `ts` | Int64 | 成交区块时间（UTC ms；按 5 个 chunk 锚点块时间线性插值，误差 <1s） |
| `block` | Int32 | BNB Chain 区块号 |
| `window` | Int32 | 所属 5m 窗口起点（UTC epoch **秒**，300 对齐） |
| `outcome` | String | 合约方向 `Up` / `Down` |
| `side` | String | **taker 方向** `BUY` / `SELL`（不是 maker 方向） |
| `price` | Float32 | 成交价（每股 USDC，0–1） |
| `size` | Float32 | 成交份数（outcome token 数） |
| `fee` | Float32 | 手续费；`side=BUY`（taker 买 outcome）以 outcome token 计（USDC 价值 = `fee × price`），`side=SELL` 以 USDC 计 |
| `txhash` | String | 交易哈希 |
| `maker` | String | maker 地址 |
| `taker` | String | taker 地址 |

**meta JSON**：月度 `meta_2026-12.json` 的 `days[day]` 记录 `rows` / `windows` /
`windows_hit` / `logs` / `unresolved` / `partial` / `zero_chunks` / `parquet_bytes` /
`complete` / `published_at`；每日 `meta_{day}.json` 另含 `tokens`（tokenId → 窗口/方向映射）
与 `markets`（slug / question / resolution / resolvedAt / feeRateBps 等）。

**注意**
- **回测取 PF 实际价格**：按 `ts <= t` 做 as-of，取 `window` 对应 `outcome` 腿的 `price`
  即可；不需要 1s/10s 盘口，也不需要补更早历史（当前只抓了 10-01 起）。
- `window` 是**秒**，币安 K 线 `close_time` 是**毫秒**，join 前先 `window * 1000`。
- 链上成交有 maker/taker 两侧方向语义：`side` 是 taker 方向，`maker` 与 `taker` 的
  P&L 互为相反数；手续费币种随 `side` 不同（见上表）。
- 2026-12-27 之后的数据尚未抓取；补数需自备 BSC RPC（`PF_RPC_URLS="url|max_span|backtrack_h"`）
  与 `PF_API_KEY`，运行 `PROJECTS["pfchain"]`。

### 3.8 `pf-chain-15m-v1`：PF 15m 链上成交

与 5m 版**同一个合约、同一个 `OrderFilled` topic**，只是用 `btc-updown-15m-{ts}` 的
token 映射筛选成交；字段 schema 与 §3.7 完全一致（11 列），`window` 为 UTC 15 分钟对齐秒。
为不与 5m 月度资产混淆，发布在独立 tag `pf-chain-15m-v1`（仍在 `bailiang0369/pf-chain-data`）。

**覆盖**：`2026-10-01` ~ `2026-12-27`（88 天，15,485,093 行，420.9 MB）：

| 资产 | 天数 | 行数 | 大小 |
|---|---|---|---|
| `pf_chain_2026-10.parquet` + `meta_2026-10.json` | 31 | 5,165,581 | 135.7 MB |
| `pf_chain_2026-11.parquet` + `meta_2026-11.json` | 30 | 4,985,594 | 136.5 MB |
| `pf_chain_2026-12.parquet` + `meta_2026-12.json` | 27 | 5,333,918 | 148.7 MB |

**获取**

```bash
gh release download pf-chain-15m-v1 -R bailiang0369/pf-chain-data \
    -p 'pf_chain_2026-12.parquet' -D ./data/pf15m
gh release download pf-chain-15m-v1 -R bailiang0369/pf-chain-data \
    -p 'meta_2026-12.json' -D ./data/pf15m
```

**消费端切片**：`pfdata.release_index.prepare_day_assets()` 通过 `PF_TAG` 选择 tag，
消费脚本设 `PF_TAG=pf-chain-15m-v1` 即可复用同一套切片逻辑（默认 `PF_TAG=pf-chain-v1` 对应 5m）。
生产补数：`PROJECTS["pfchain15moct"]` / `pfchain15mnov` / `pfchain15mdec`，或给 `pfdata.daily`
设 `PF_WINDOW_MIN=15 PF_TAG=pf-chain-15m-v1 OUT_DIR=/kaggle/working/pf_chain_15m`。

---

## 4. 时间对齐（最容易踩的地方）

**先看你的数据是哪一层**：`ob-dataset-vol8`、`ob-fine-1s` 已转成 `close_time`，可以**直接
join**；只有 `data-merged` / `data-YYYY-MM` 的原始 `bucket` 才差一分钟。

| 数据 | 时间列 | 语义 |
|---|---|---|
| `vision-base` | `close_time` | 该 bar 的**结束**时刻 +1ms = 下一分钟起点。例：`2026-06-01T00:00:00.000Z` 对应 bar 覆盖 `05-31 23:59:00 ~ 06-01 00:00:00` |
| `vision-1s-spot` | `close_time` | 同上，1s 粒度：`close_time = 秒结束 + 1ms = 下一秒起点` |
| `ob-dataset-vol8` | `close_time` | 同 `vision-base`（`close_time = bucket + 60000` 已由生产端换算），**直接 join** |
| `ob-fine-1s` | `close_time` | `close_time = bucket + 1000`（1s 右闭），与 1m 同一坐标系，直接 join |
| `data-merged` / `data-YYYY-MM` | `bucket` | 该分钟**起点**，状态取 `[bucket, bucket+60s)` 内最后一条消息之后 |
| `pf-chain-data` | `ts` / `window` | `ts` 成交时间（ms），`window` 5m 窗口起点（**秒**） |

```python
# 订单簿特征 + K 线：同键，直接 join（推荐路径）
feat = k.join(ob, on="close_time", how="inner")

# 1s LOB 与 1m K 线：ob-fine-1s 每秒一行，按秒筛选或重采样到分钟
f_min = f_1s.filter(pl.col("close_time") % 60_000 == 0)   # 每分钟最后一秒的盘口状态
```

**对齐公式**（原始 band/mid 才需要）：同一根 bar 的盘口状态是

```python
bucket == close_time - 60_000
```

也就是 `close_time` 是**右开区间标签**，`bucket` 是**左闭区间标签**。生产端已把
`close_time + 1ms` 规整成整分钟边界，直接相减 60000 即可。

```python
# 把订单簿挂到 K 线上
feat = vision.join(ob_mid, left_on=(pl.col("close_time") - 60_000), right_on="bucket")
```

> **错位不会报错，只会静默错一分钟。** 两边都是连续分钟序列，直接用
> `close_time == bucket` join **也能匹配上**（实测 44,639 行里匹配上 44,579 行），
> 只是每一行都配到了相邻一分钟的盘口。第一次接数据务必跑 §6 末尾的对齐校验。

**月份切分按 `close_time` 的月归属**（不是按 bar 起点）。实测：

| 文件 | 行数 | 首行 `close_time` | 末行 `close_time` |
|---|---|---|---|
| `2025-07`（首月） | 44,639 | `07-01 00:01` | `07-31 23:59` |
| `2025-08` | 44,640 | `08-01 00:00` | `08-31 23:59` |
| `2026-06` | 43,200 | `06-01 00:00` | `06-30 23:59` |

读法：**每个月的文件都含"上月最后一根 bar"**（`close_time` 正好是当月 1 日 00:00），
并把"本月最后一根"推到下月文件。逐月拼接无缺口；单独拿一个月做回测，边界整体左移一分钟。
长周期回测请**先全量拼接再按自己的窗口切**。

**1s 文件月份边界**：`ob_v8_BTCUSDT_1s_{YYYY-MM}.parquet` 同样是 `close_time` 按月归属；
`close_time` 严格 1000ms 递增（连续 1s 网格），缺秒保留行（`ob_missing=1`），所以 1s 文件
不需要像原始 `data-merged` 那样处理重复行。

---

## 5. 统一读取入口：`quant_core.data`

`kaggle_tools/quant_core/data/` 按 `DATA_SPEC.md` 的规格屏蔽载体差异（GitHub Release /
Kaggle Dataset），自动单文件下载、去重、排序；**不会整包拉大数据**。

```python
from quant_core.data import load_standard, load_raw, get_spec, assert_horizon

# 1m K 线（GitHub Release，年度文件）
k = load_standard("L1", "kline", "1m", "BTCUSDT", periods=[2025, 2026])

# 1s 现货（Kaggle Dataset，按年单文件下载）
s = load_standard("L1", "kline", "1s", "BTCUSDT", periods=["2026"])

# 1m 订单簿特征（GitHub Release，月度文件）
ob = load_standard("L2", "lob", "1m", "BTCUSDT", periods=["2026-12"])

# 1s 订单簿特征（Kaggle Dataset，月度单文件；horizon 必须 <=5）
spec = get_spec("L2", "lob", "1s")
assert_horizon(spec, 3)
f = load_standard("L2", "lob", "1s", "BTCUSDT", periods=["2026-12"], horizon_min=3)
```

当前规格表（`quant_core.data.spec_table()`）：

| layer | kind | gran | 市场 | 载体 | source | 时间列 | 半衰期 / horizon 上限 | 当前发布状态 |
|---|---|---|---|---|---|---|---|---|
| L1 | kline | 1m | um+spot | GitHub Release | `vision-base` | `close_time` | 无 | 14 文件，2020 ~ 最新 |
| L1 | kline | 1s | spot | Kaggle Dataset | `byh850515/vision-1s-spot` | `close_time` | 无 | 20 文件，2017-08 ~ 2026-12-27 |
| L2 | lob | 1m | futures+spot | GitHub Release | `ob-dataset-vol8` | `close_time` | 无 | 19 文件，2025-07 ~ 2026-12 |
| L2 | lob | 10s | futures+spot | Kaggle Dataset | `byh850515/ob-fine-10s` | `close_time` | 30s / **H ≤ 5min** | **规格预留，尚未发布** |
| L2 | lob | 1s | futures+spot | Kaggle Dataset | `byh850515/ob-fine-1s` | `close_time` | 10s / **H ≤ 5min** | 18 文件，2025-07 ~ 2026-12 |

- `QUANT_CACHE_DIR` 可覆盖本地缓存根目录；未设置时按常见布局查找，最后回退 `./data/vision`。
- `load_standard(..., periods=None)` 默认只取当前年（year 类）或最近 1 个月（month 类），
  避免无边界下载全量 1s / 细 LOB 数据；建议始终显式传 `periods`。
- `load_raw(symbol, kline_from=2020, gran="1m", tag="vision-base")` 是旧接口，一次拉全历史
  K 线；新代码优先用 `load_standard`。
- `load_standard` 对 `L2 lob 10s` 会找 `ob_v8_{SYMBOL}_10s_{YYYY-MM}.parquet`，但该 Dataset
  尚未发布（当前只有 `ob-fine-1s`）；10s 规格保留给后续超短周期实验。

---

## 6. 最小可跑样本与整合示例

### 6.1 最小样本（接新项目先跑这个）

最小组合 = **1 年 K 线 + 1 个月订单簿特征**，约 55 MB，足够验证读表、对齐、列名：

```bash
python tools/fetch_release.py --tag vision-base \
    --pattern 'BTCUSDT_1m_klines_2025.parquet' --dest ./data/vision
python tools/fetch_release.py --tag ob-dataset-vol8 \
    --pattern 'ob_BTCUSDT_2025-08.parquet' --dest ./data/ob
```

```python
import polars as pl
k = pl.read_parquet("data/vision/BTCUSDT_1m_klines_2025.parquet")
ob = pl.read_parquet("data/ob/ob_BTCUSDT_2025-08.parquet")
print(k.shape, ob.shape)                       # (525600, 15)  (44640, 185)
df = k.join(ob, on="close_time", how="inner")   # 两侧同键，直接 join
print(df.shape, df["ob_f_ret_1m_bps"].null_count())
assert df.height > 44_000
```

> Windows PowerShell 不支持 `<<'PY'` heredoc，把中间那段存成 `check.py` 再 `python check.py`。

### 6.2 从原始 band/mid 自己拼研究表（要自定义特征时才需要）

> 只要现成订单簿特征就别走这里：`ob-dataset-vol8` 已经是 `close_time` 主键，
> `k.join(ob, on="close_time")` 一行搞定。

```python
"""把 vision-base + 订单簿 mid 按分钟对齐成一张研究宽表。"""
import polars as pl
from pathlib import Path

VISION = Path("./data/vision")   # BTCUSDT_1m_klines_*.parquet
OB = Path("./data/ob")           # binance_futures_minute_band_mid_*.parquet


def load(symbol: str, years: list[int], months: list[str],
         exchange: str = "binance_futures"):
    # 1) K 线侧：统一坐标 close_time -> 分钟起点 bucket
    k = (
        pl.scan_parquet([VISION / f"{symbol}_1m_klines_{y}.parquet" for y in years])
        .select((pl.col("close_time") - 60_000).alias("bucket"),
                pl.exclude("close_time"))
    )
    # 2) 订单簿侧：必须去重（存在完全重复的 bucket 行），再改列名避免撞车
    ob = (
        pl.scan_parquet([OB / f"{exchange}_minute_band_mid_{m}.parquet" for m in months])
        .unique(subset="bucket", keep="last")
        .rename({"mid": "ob_mid"})
    )
    # 3) 内连接：只保留两边都有的分钟
    return k.join(ob, on="bucket", how="inner").sort("bucket"), k, ob


lf, k, ob = load("BTCUSDT", [2025], ["2025-07", "2025-08"])
df = lf.collect()          # 小体量随便 collect；全量请保持 lazy 或按年/月分批处理
print(df.shape, df.columns)
```

**对齐校验（务必做一次，尤其第一次接数据时）**

```python
k_n = k.select(pl.len()).collect().item()
ob_n = ob.select(pl.len()).collect().item()
j_n = df.height
print(f"vision={k_n} ob={ob_n} joined={j_n} 丢分钟={(k_n - j_n) / k_n:.4%}")

assert abs(k_n - ob_n) / k_n < 0.001, (k_n, ob_n)
assert j_n > k_n * 0.999, (j_n, k_n)
assert k.select(pl.col("bucket").is_sorted()).collect().item()
assert k.select(pl.col("bucket").diff().drop_nulls().max()).collect().item() == 60_000
```

> 如果漏写 `- 60_000`，`j_n` 依然接近 `k_n`（都是连续分钟序列），**只有断言通不过时才发现**。

---

## 7. 常见坑

- **用 `close_time` 直接 join `bucket`** → 能 join 上，但每行配到相邻一分钟的盘口，静默错位。
  先减 60000（`ob-dataset-vol8`/`ob-fine-1s` 已换算，直接 join）。
- **mid 文件不去重直接 join** → 完全重复行会放大结果，先 `unique(subset="bucket")`。
- **把 `bucket` / `close_time` 当 datetime 用** → 都是 Int64 ms（PF 的 `window` 是 Int64 秒）。
  `pl.from_epoch(pl.col("close_time"), time_unit="ms")` 转。
- **只用单月文件切训练/测试窗口** → 边界偏一分钟（见 §4）。全量拼完再切。
- **整包下载 Kaggle Dataset** → `vision-1s-spot` 6.84 GB、`ob-fine-1s` 11.02 GB；
  一定用 `-f <file>` 单文件下载或 `load_standard(periods=[...])`。
- **把 1s 盘口特征用到 15m/30m/日线** → 半衰期约 10s，`load_standard(..., horizon_min=15)`
  会直接拒绝；1s 现货 K 线不受此限。
- **以为 1s 表缺秒是缺行** → `ob-fine-1s` 保留连续 1s 网格，缺秒是 `ob_mid=null` + `ob_missing=1`；
  1s 现货 K 线才是缺行（源端缺口）。
- **以为 `ob-features` 和 `ob-dataset-vol8` 同口径** → 前者是旧固定 bps（`b0..b4`），不可混用。
- **拉 `data-YYYY-MM` 当消费数据** → 11 GB 中间态；正常消费用 `ob-dataset-vol8` / `data-merged`。
- **以为 base 表有 `basis` / metrics / aggTrades 列** → 2026-11 已删；见 §3.1。
- **把 PF 的 `side` 当 maker 方向 / 把 fee 统一当 USDC** → `side` 是 taker 方向；
  BUY 分支 fee 以 outcome token 计（USDC 价值 = `fee × price`），SELL 分支才是 USDC。
- **把 PF 的 `window`（秒）直接和币安 `close_time`（毫秒）比较** → 先 `window * 1000`。
- **以为 band 是全档** → 只到 mid ±0.3%，深度/斜率类特征基于截断盘口。
- **匿名高频调用 GitHub API** → 60 次/小时限流；设 `GH_TOKEN` 或直接用 Release 直链下载。
- **以为所有数据每天更新** → 只有 `vision-base` 是每日自动；其余按需/手动重跑，覆盖范围见 §2。

---

## 8. 生产端在哪（要重跑/扩窗口时才看）

| 产物 | 生产入口 | 说明 |
|---|---|---|
| `vision-base` | `binance_vision/pipeline_daily.py`（每日，`.github/workflows/vision-daily.yml`，UTC 06:17）<br>`binance_vision/kaggle/pipeline_run.py` / `vision_run.py`（批量回填）<br>`binance_vision/run_base_table_cloud.sh` | 日常：`update` 补 UTC 昨天 → 并入**当年**年度 parquet → 覆盖发布；历史年份不重写；首次/补洞用 `backfill --start ...` |
| `vision-1s-spot` | `binance_vision/pipeline_1s.py` + 根目录 `pipeline_1s_run.py`（`PROJECTS["vision1s"]`，slug `byh850515/vision-spot-1s-klines-l1`，`repos="bn_hisdata"`） | 默认增量：先列线上 Dataset 文件 → 逐个 `-f` 下载 staging → 合并 UTC 昨天 → 整包发布；seeding 未全部成功拒绝发布；源站当日未发布（404）跳过 |
| `data-YYYY-MM` | `orderbook/kaggle/run_orderbook.py` | 逐天 `pipeline.py` → 打包 `{date}.zip` 上传；手动/批量，需 `CHD_API_KEY` |
| `data-merged` | `orderbook/kaggle_merge/merge_run.py` | 拉每日 zip → `merge_monthly.py` → 传 `data-merged` |
| `ob-features-vol8` / `ob-dataset-vol8` | `features/kaggle/run_features.py`（另有 `run_eth.py` / `run_ob_binmode.py`） | 直接拉 `data-YYYY-MM` 日包 → `ob_features.py` 算 L1 → `build_ob_dataset.py` 全窗口滚动 → 传 L1 与 `ob_BTCUSDT_{m}.parquet` + 单文件 `ob_BTCUSDT.parquet`；K 线不在链路里 |
| `ob-fine-1s` | `ob_fine_run.py`（`PROJECTS["obfine1s"]`；并行 `obfine1sb1..b8` 纯构建 + `obfine1spub` 汇总发布，slug `byh850515/ob-fine-1s-*`，`repos="bn_hisdata"`）<br>`ob_fine_patch.py`（`PROJECTS["obfine1spatch"]`）<br>`ob_fine_validate.py`（`PROJECTS["obfine1sval"]`）<br>`ob_fine_hour_diag.py`（`PROJECTS["obfine1sdiag"]`） | 逐小时拉 R2 → 1s sparse 重建 → vol8 分箱 → 月度连续 1s 网格 → `byh850515/ob-fine-1s`；`MONTHS=YYYY-MM,YYYY-MM` 可单 kernel 跑多月；`RECOVER_FROM` 可汇总多个 kernel output 复活发布 |
| `pf-chain-data` | `pfdata/daily.py`（`PROJECTS["pfchain"]`，slug `byh850515/pf-chain-daily-v1`，`repos="bn_hisdata"`）<br>`pfdata/seed_month.py`（`PROJECTS["pfseed"]`）<br>`tools/pf_backfill.py`（本地分批编排） | `daily.py` 按 UTC 日抓 OrderFilled → 过滤本市场 → 每日 parquet → 月度文件覆盖发布；关键 env：`DATES` / `START_DATE` / `END_DATE`、`PUBLISH=1`、`BATCH_PUBLISH=1`、`PF_CHUNK_WORKERS`、`PF_RPS`、`PF_RPC_URLS`、`PF_API_KEY`、`PF_CHUNK`、`SKIP_PUBLISHED` |

- 凭据一律走环境变量或 Kaggle Secrets（`GH_TOKEN` / `CHD_API_KEY` / `KAGGLE_USERNAME` /
  `KAGGLE_KEY` / `PF_API_KEY` / `PF_RPC_URLS`），**代码里不留密钥**（仓库是 public）。
- 扩窗口 = 改脚本里的 `START` / `END` 重推内核，产物按月增量，已有月份自动 skip；
  边界月的 L1 会按 `close_time` 覆盖度自动判定并重算覆盖上传。
- 订单簿链路（`data-YYYY-MM` → `data-merged` / `ob-features-vol8` / `ob-dataset-vol8`）目前
  **按需/按月重跑**，需要 `CHD_API_KEY`；`ob-fine-1s` 走 R2 原始小时文件（`CHD_API_KEY`）。
- 测试：`python -m pytest -q`（仓库根，约 10s）；`orderbook/bench_r2_speed.py`、
  `orderbook/test_download.py` 是手动联网脚本，不参与收集。
