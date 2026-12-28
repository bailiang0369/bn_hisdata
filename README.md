# bn_hisdata

BTCUSDT 历史数据工程。按数据源与处理逻辑分模块组织：

- `orderbook/` — L2 订单簿（CryptoHFTData / Binance local-depth diff）。从原始每小时
  snapshot+update 文件重建分钟级定宽（±0.3%）盘口快照。详见
  `orderbook/docs/orderbook_lessons.md`。
- `binance_vision/` — K 线 / aggTrades / metrics，直接来自官方
  `https://data.binance.vision`。下载并清洗成 parquet（默认）或 CSV：统一表头、
  klines 拆成主动买/卖成交量（`buy_vol` / `sell_vol`）、校验和校验、按天/按月、
  断点续传。处理逻辑与订单簿完全不同，故独立成模块。踩坑与决策史见
  `binance_vision/docs/binance_vision_lessons.md`。
- `features/` — 在分钟快照之上算订单簿特征（L1 截面 → 全窗口滚动），产物发
  `ob-dataset-vol8`。口径见 `features/docs/feature_spec.md`。

## 已发布的数据（下游项目直接取，不用跑管线）

parquet 已经发布在本仓库的 GitHub Release，1 分钟粒度（UTC，Int64 毫秒时间戳）：

| Release | 内容 | 资产命名 | 体量 |
|---|---|---|---|
| `vision-base` | **原始 1m K 线**（um + spot 各 7 列，15 列；不是衍生特征），BTCUSDT / ETHUSDT，**`2020-01-01` 至今**，每天自动更新 | `{SYMBOL}_1m_klines_{YYYY}.parquet`（**每标的每年一个**，当年那份持续增长） | ~20–30 MB / 年 |
| `ob-dataset-vol8` | **订单簿特征**（185 列，仅盘口、不含 K 线），BTCUSDT，`2025-07` ~ `2026-10` | `ob_BTCUSDT_{YYYY-MM}.parquet`（逐月）<br>`ob_BTCUSDT.parquet`（全窗口，推荐） | 16–26 MB/月，全窗口 375 MB |
| `ob-features-vol8` | 订单簿 L1 截面中间态（重算数据集时用，消费端不需要） | `ob_features_{exchange}_{YYYY-MM}.parquet` | ~250 MB / 32 个 |
| `data-merged` | L2 订单簿分钟快照（futures + spot，自己算盘口特征时才用） | `{exchange}_minute_band[_mid]_{YYYY-MM}.parquet` | 10.5 GB / 64 个 |
| `data-{YYYY-MM}` | 重建中间态（每日 zip，**消费端用不到**） | `{YYYY-MM-DD}.zip` | ~10 GB |

一行取数（`vision-base` 全部年份 = 2 个文件；订单簿特征按月或整份）：

```bash
python tools/fetch_release.py --tag vision-base --pattern 'BTCUSDT_*' --dest ./data/vision
python tools/fetch_release.py --tag ob-dataset-vol8 --pattern 'ob_BTCUSDT.parquet' --dest ./data/ob
python tools/fetch_release.py --tag data-merged --pattern '*minute_band_mid_*' --dest ./data/ob

# 只想要一个月（接新项目先跑这个级别的样本，约 26 MB）
python tools/fetch_release.py --tag ob-dataset-vol8 --pattern 'ob_BTCUSDT_2025-08.parquet' --dest ./data/ob
```

两个主用数据集**主键相同**（`close_time`），直接 `join`：

```python
import polars as pl
k = pl.scan_parquet("data/vision/BTCUSDT_1m_klines_2025.parquet")
ob = pl.scan_parquet("data/ob/ob_BTCUSDT_2025-08.parquet")
lf = k.join(ob, on="close_time", how="inner")     # 不需要 -60000，那是 data-merged 的 bucket
```

> 只有 K 线是每天自动更新的；订单簿链路需要 CryptoHFTData 的 `CHD_API_KEY`，
> 目前**按需/按月重跑**（`run_orderbook.py` → `merge_run.py` → `run_features.py`），
> 最新覆盖到 `2026-10`。

为什么按年切而不发一个全量文件：全量单文件意味着每天更新都要下载整个历史、再重传
整个历史，IO 随历史线性增长；按年后增量只碰当年那一个文件，历史年份写完即冻结。

已知缺口（源站缺失，不是管线问题）：`2026-10-28` 合约侧日度文件在
`data.binance.vision` 上不存在（现货有），15 列需要两侧都有，故整天缺失；另有
少数交易所停摆日只有 1085–1439 根（如 `2020-02-19` 1085 根，两标的完全一致）。
逐日明细见 [`DATA_STATUS.md`](DATA_STATUS.md)。

**schema、时间对齐口径、整合示例、踩坑清单见[`DATA_ACCESS.md`](DATA_ACCESS.md)**。
`vision-base` 与 `ob-dataset-vol8` 都是 `close_time`，直接 join；只有 `data-merged`
的原始 `bucket` 与它差**一分钟**（`bucket == close_time - 60000`），写漏了不会报错，
只会静默错位。

## 全链路一键（推荐）

`run_all_cloud.sh` 串起两个模块的完整下载与处理，每步断点续传，中断后重跑同一条
命令即可：

```bash
git clone https://github.com/bailiang0369/bn_hisdata.git ~/bn_hisdata
cd ~/bn_hisdata
tmux new -s data
CHD_API_KEY=xxx bash run_all_cloud.sh 2>&1 | tee run_all.log
```

步骤：① vision klines → K 线基础表（15 列） → ② orderbook R2 下载+分钟快照
（按天，原始即删）→ ③ orderbook 月度聚合。（metrics / aggTrades 2026-11 起不做）
可用 `SKIP_VISION=1` / `SKIP_ORDERBOOK=1` 只跑一半；`START/END/JOBS/LEAN`
环境变量可覆盖（默认窗口 `2025-06-01 ~ 昨天`）。

**要在不会被闲置回收的机器上跑**，系统盘 40GB+ 即可（原始按天删，峰值只压当天
数据，最终产物 ~10GB）。时长参考（~490 天窗口）：vision 1–3h，orderbook 两市场
串行 ~17h（弱机下限；4+ vCPU 约 6–10h，实测与调优记录见
`orderbook/docs/orderbook_lessons.md` §7 / §11）。

## orderbook 模块

运行方式（从仓库根目录）：

```bash
# 端到端：下载 -> 重建快照 -> 删除原始 -> 清内存（按天/按区间）
python orderbook/pipeline.py --date 2026-10-12
python orderbook/pipeline.py --start-date 2025-06-01 --end-date 2025-06-30 --download r2

# 内存较小的机器省内存：sparse 模式（中间结构小 8 倍、快 ~15%，
# 任一分钟窗口不可证明时自动回退 dense，见 orderbook/docs/orderbook_lessons.md §12）
python orderbook/pipeline.py --date 2026-10-12 --mode sparse

# 单独步骤
python orderbook/download_day.py --date 2026-10-12 --exchange binance_spot        # 匿名 API 下载
python orderbook/download_orderbook_s3.py --date 2026-10-12                       # R2 直连（需 CHD_API_KEY）
python orderbook/build_minute_snapshots.py --date 2026-10-12 --exchange binance_spot
python orderbook/validate_snapshot_consistency.py --date 2026-10-12 --exchange binance_spot

# 把每日窄表聚合成月度 parquet（特征计算的折中粒度，可选）
python orderbook/merge_monthly.py --dest-root orderbook/data
```

> 重建模式：默认 **dense**（零 caveat 参照实现）。`pipeline.py` / `build_minute_snapshots.py`
> 的 `--mode` 可切换为 `sparse`（省内存/提速，自动回退 dense）；`run_all_cloud.sh`
> 用 `MODE=dense|sparse` 环境变量控制（默认 dense）。产物完全一致（带内逐帧相等）。
>
> 在 **Kaggle** 上跑本模块并归档到 Kaggle Dataset 的完整步骤见
> `orderbook/docs/kaggle_runbook.md`（含断点续传、跨会话持久化、发布前校验门禁设计）。

## features 模块（订单簿特征）

`orderbook/` 只负责把原始逐笔重建成分钟快照；**特征工程在 `features/`**：

```
data-YYYY-MM 日包 ──> ob_features.py ──> L1 截面（61 列/交易所）
                                          │ 全窗口 reindex + 滚动（跨月不截断）
                                          ▼
                              build_ob_dataset.py ──> ob_BTCUSDT_{m}.parquet / ob_BTCUSDT.parquet
```

```bash
# 单月 L1（本地冒烟要加 --limit-rows；全量在 Kaggle 上跑）
python features/ob_features.py --band 'orderbook/data/2026-09-*/*_minute_band.parquet' \
    --mid 'orderbook/data/2026-09-*/*_minute_band_mid.parquet' --out /tmp/l1.parquet
# 全窗口滚动 + 校验 -> 月度 / 单文件
python features/build_ob_dataset.py --fut '/tmp/l1_futures_*.parquet' \
    --spot '/tmp/l1_spot_*.parquet' --out-dir /tmp/ob
```

列口径（分箱、公式、前视约定）见 [`features/docs/feature_spec.md`](features/docs/feature_spec.md)；
取数可直接看 [`DATA_ACCESS.md`](DATA_ACCESS.md) §3.3，不用自己跑。

## pfdata 模块（PF 链上成交数据）

Predict.fun 5m BTC Up/Down 在 BNB Chain 上的 `OrderFilled` 逐笔成交，按 UTC 日抓取并发布到
`bailiang0369/pf-chain-data`（固定 tag `pf-chain-v1`，月度 `pf_chain_{YYYY-MM}.parquet` +
`meta_{YYYY-MM}.json` 覆盖更新，历史 `data-YYYY-MM-DD` tag 只读保留）。

- `pfdata/daily.py` — Kaggle 入口：RPC 拉日志 → 过滤本市场成交 → 每日 parquet → 月度发布
  （env：`DATES` / `START_DATE` / `END_DATE`、`PUBLISH`、`BATCH_PUBLISH`、`PF_RPC_URLS`、
  `PF_RPS`、`PF_CHUNK_WORKERS`、`PF_API_KEY`）
- `pfdata/seed_month.py` — 把历史每日 tag 引导为月度资产（一次性）
- `pfdata/release_index.py` — 月度/每日 tag 读取与切片索引（消费端 `prepare_day_assets`）
- `tools/pf_backfill.py` — 本地回填编排（自动分批推送 `bn_bt/kaggle_launcher.py --project pfchain`）

发布仓库是公开的 `bailiang0369/pf-chain-data`；策略/审计脚本仍在私有 `bn_bt/pfchain/`。

## binance_vision 模块

### 每日增量（Release 里的 `vision-base` 就是它产出的）

```bash
python binance_vision/pipeline_daily.py update                       # 补到 UTC 昨天，只改当年文件
python binance_vision/pipeline_daily.py backfill --start 2020-01-01  # 首次回填 / 补历史缺口
python binance_vision/pipeline_daily.py audit                        # 体检：逐年缺口明细
python binance_vision/pipeline_daily.py prune-legacy --yes           # 清掉旧月度资产（先不带 --yes 看清单）
```

`.github/workflows/vision-daily.yml` 每天 UTC 06:17 自动跑一次并提交
`DATA_STATUS.md`。按"已覆盖到哪一天"推进，漏跑几天、数据源延迟发布都会在下次运行
自动补齐；目标日 404 只跳过，不算失败。

**批量回填走 Kaggle**（`binance_vision/kaggle/pipeline_run.py`）：2020 至今要下
84 个月度 zip，本地跨境网络单请求几十秒到几分钟，机房 1 秒就能拿完一个月。
回填用月度文件（1 次请求换 ~30 次日度请求），7 年两标的共 168 个请求、约 2 分钟。

```bash
# 下载 + 清洗，默认输出 parquet（--format csv 可输出 CSV 便于肉眼检查）
# 整月 klines：每个 market×symbol 一个 zip。
# 注意 monthly 按整月取文件，起止日期中的“日”会被忽略。
python binance_vision/download_binance_vision.py --market both --symbol all \
    --category klines --interval 1m --granularity monthly \
    --start-date 2025-06-01 --end-date 2025-06-30

# 同月 metrics：Binance 只发布日度文件，--granularity monthly 会自动跳过，
# 需要另跑一条日度命令（6 月 = 每符号 30 个文件）
python binance_vision/download_binance_vision.py --market um --symbol all \
    --category metrics --granularity daily \
    --start-date 2025-06-01 --end-date 2025-06-30

# aggTrades（微观结构特征来源）：注意 --category all 只含 klines + metrics，
# 不含 aggTrades，必须显式指定。aggTrades 只有日度文件（月度文件不存在），
# 且体积大（BTCUSDT um 单日 ~1M 笔），建议 -j 提高并发。两个市场都要下。
python binance_vision/download_binance_vision.py --market both --symbol all \
    --category aggTrades --interval 1m --granularity daily \
    --start-date 2025-06-01 --end-date 2025-06-30 -j 8
```

> aggTrades 两种真实格式（下载器已自动适配，输出统一为毫秒）：
> um = 7 列有表头、毫秒时间戳；spot = 8 列无表头、微秒时间戳。

```bash
# 默认即基础表：um+spot 1m klines，含现货 OHLC，15 列，全流式 lazy 管道。
# aggTrades 默认跳过（2026-11 实测后判定不做，见 DATA_ACCESS §3.1）。
# 输出 {symbol}_base_features_1m.parquet
python binance_vision/build_master_features.py --symbol BTCUSDT

# 可选：只有确实需要那 20 列逐笔微观特征时才加 --with-agg，
# 此时缺 um aggTrades 会硬失败（缺 spot 只警告）。
python binance_vision/build_master_features.py --symbol BTCUSDT --with-agg

# 单元测试（从仓库根运行；conftest.py 负责把仓库根加入 sys.path）
# 全仓约 45 个用例、10s 内跑完；联网的手动脚本（test_download.py / bench_r2_speed.py）不参与收集
python -m pytest -q
```

aggTrades 特征按 1m 窗口聚合后 join 到宽表（窗口右边界 == K 线 `close_time`），
um 侧加 `um_agg_` 前缀、spot 侧加 `spot_agg_` 前缀。只保留 K 线给不了的部分：

- 分钟内价格分布：`vwap_disparity` / `price_robust_zscore` / `price_median` /
  `price_mad`（K 线只有 OHLC 四个价格点，不知道分钟内的典型成交价在哪）；
- 真实已实现波动及方向分解：`rv` / `rv_up` / `rv_down` / `semi_var_ratio`
  （K 线只能用 (high-low)/close 或上下影线近似）；
- 成交到达时间结构：`dt_mean` / `dt_std`（K 线的 `count` 只给笔数，给不了
  “均匀铺开 vs 几秒爆发后死寂”）；
- 跨市场 `rv_dominance`：`>0` 波动由合约端主导（杠杆盘换手、连环爆仓、
  资金费压力），`<0` 源在现货的真实买卖盘；需要两个市场都有 aggTrades。

与 K 线冗余的（`trade_count`、主动买卖量、`volume`/`turnover`、OHLC）和拆单
环境下无意义的大单统计（`qty_*`、`sweep_depth`）均已剔除，理由见
`build_aggtrade_features.py` 文档字符串。

> 磁盘吃紧时（清洗后 aggTrades ~25MB/天/市场/符号，全窗口两市场可达 100GB
> 量级）可先按天预聚合再删原始；之后 `build_master_features` 自动优先使用
> `aggTrades/{symbol}/features/*_feat_1m.parquet`：
>
> ```bash
> python binance_vision/build_aggtrade_features.py --input \
>     binance_vision/data/um/daily/aggTrades/BTCUSDT --timeframe 1m
> ```
>
> 两市场 aggTrades 一键（下载 + 预聚合 + 重建 master）：
> `bash binance_vision/run_aggtrades_cloud.sh`。

数据默认落在各模块自己的 `data/` 目录（已在 `.gitignore` 中忽略，不入库）。项目依赖见
根目录 `requirements.txt`（`polars`、`zstandard`）。
