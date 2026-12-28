# bn_hisdata

币安历史数据 + Predict.fun 链上成交的**数据工程仓库**。所有产物发布到 GitHub Release 或
Kaggle Dataset，下游项目直接取数，**不需要 clone 本仓库重跑管线**。

- 完整取数指南（每种数据的覆盖、schema、获取命令、踩坑）：[`DATA_ACCESS.md`](DATA_ACCESS.md)
- 分层 / 命名 / 载体 / 半衰期规范：[`DATA_SPEC.md`](DATA_SPEC.md)
- 1m K 线每日更新状态：[`DATA_STATUS.md`](DATA_STATUS.md)（自动生成）

## 已发布的数据（截至 2026-12-28）

| 数据 | 内容 | 覆盖 | 文件 / 体量 | 载体 | 怎么取 |
|---|---|---|---|---|---|
| `vision-base` | 1m K 线（um+spot，15 列），BTCUSDT/ETHUSDT | 2020-01-01 ~ 2026-12-27（每日自动更新，见 `DATA_STATUS.md`） | 14 个年度 parquet，~352 MB | GitHub Release | `tools/fetch_release.py` / `load_standard` |
| `vision-1s-spot` | 1s 现货 K 线（8 列），BTCUSDT/ETHUSDT | 2017-08-17 ~ 2026-12-27 | 20 个年度 parquet，6.84 GB | Kaggle Dataset `byh850515/vision-1s-spot` | `kaggle datasets download -f` / `load_standard` |
| `ob-dataset-vol8` | 1m 订单簿特征（185 列），BTCUSDT | 2025-07 ~ 2026-12（18 个月） | 全窗口 448.3 MB + 18 个月度，合计 ~900 MB | GitHub Release | `fetch_release.py` / `load_standard` |
| `ob-fine-1s` | 1s 订单簿特征（91 列），BTCUSDT 合约 | 2025-07 ~ 2026-12（18 个月） | 18 个月度，合计 ~11.02 GB | Kaggle Dataset `byh850515/ob-fine-1s` | 单文件下载 / `load_standard`（H≤5min） |
| `data-merged` | 原始窄带盘口分钟快照（band + mid），futures/spot | 2025-07 ~ 2026-12（18 个月） | 72 个 parquet，~11.42 GB | GitHub Release | `fetch_release.py`（仅自定义特征时用） |
| `ob-features-vol8` | 订单簿 L1 截面中间态，futures/spot | 2025-07 ~ 2026-12（18 个月） | 36 个 parquet，~273 MB | GitHub Release | `fetch_release.py` |
| `data-YYYY-MM` | 订单簿重建中间态（每日 zip） | 2025-07 ~ 2026-12（18 个月；12-20 源端缺失） | 18 个 release，~11.58 GB | GitHub Release | 仅重跑管线/排障 |
| `ob-features` | **历史**固定 bps 分箱 L1 截面 | 2025-07 ~ 2026-10（16 个月） | 32 个 parquet，~245 MB | GitHub Release | 旧口径，勿与 vol8 混用 |
| `pf-chain-data` | PF 5m 链上成交（11 列）+ meta | 2026-10-01 ~ 2026-12-27 | 月度 `pf_chain_2026-12.parquet` 1,270.2 MB（27 天，49,905,003 行）+ 每日 tag 10-01~12-12 | GitHub Release `bailiang0369/pf-chain-data` | `gh release download` / `pfdata.release_index` |
| `pf-chain-15m-v1` | PF 15m 链上成交（同 11 列）+ meta | 2026-10-01 ~ 2026-12-27 | 3 个月度 parquet，合计 420.9 MB / 15,485,093 行 | GitHub Release `bailiang0369/pf-chain-data` | `gh release download` / `PF_TAG=pf-chain-15m-v1` |

> 历史 `merged-features` 已退役，不再发布；新项目用 `vision-base` + `ob-dataset-vol8` 按
> `close_time` 直接 join。完整说明见 [`DATA_ACCESS.md`](DATA_ACCESS.md) §2–§3。

### 三行取数

```bash
# 1m K 线（GitHub Release）
python tools/fetch_release.py --tag vision-base --pattern 'BTCUSDT_*' --dest ./data/vision

# 1m 订单簿特征（全窗口单文件）
python tools/fetch_release.py --tag ob-dataset-vol8 --pattern 'ob_BTCUSDT.parquet' --dest ./data/ob

# 1s 订单簿特征（Kaggle Dataset，只拉一个月，不要整包下载）
kaggle datasets download -d byh850515/ob-fine-1s \
    -f ob_v8_BTCUSDT_1s_2026-12.parquet -p ./data/ob1s --unzip
```

```python
from quant_core.data import load_standard
k  = load_standard("L1", "kline", "1m", "BTCUSDT", periods=[2025, 2026])
s  = load_standard("L1", "kline", "1s", "BTCUSDT", periods=["2026"])
ob = load_standard("L2", "lob", "1m", "BTCUSDT", periods=["2026-12"])
f1 = load_standard("L2", "lob", "1s", "BTCUSDT", periods=["2026-12"], horizon_min=3)
```

## 仓库模块

| 目录 / 入口 | 负责 |
|---|---|
| `binance_vision/` | Binance Vision K 线 / aggTrades / metrics 下载与清洗：`pipeline_daily.py`（1m `vision-base`，每日自动）、`pipeline_1s.py`（1s 现货 `vision-1s-spot`） |
| `orderbook/` | L2 原始逐笔（snapshot+update）→ 分钟窄带快照 `data-YYYY-MM` / `data-merged`；`ob_reconstruct.py` 支持 1m/1s sparse 重建 |
| `features/` | 1m 订单簿特征 `ob_features.py` / `ob_rolling.py` / `build_ob_dataset.py`（`ob-features-vol8`、`ob-dataset-vol8`）；`ob_fine.py` 为 1s 细粒度盘口特征 |
| `pfdata/` | Predict.fun 5m 链上成交数据管线：`daily.py`（抓取+月度发布）、`seed_month.py`、`release_index.py`（消费端切片索引） |
| `tools/` | `fetch_release.py`（GitHub Release 下载工具）、`pf_backfill.py`（PF 回填编排）、`push_*` 辅助 |
| 顶层入口 | `pipeline_1s_run.py`（Kaggle 1s 现货）、`ob_fine_run.py`（Kaggle 1s LOB 构建/发布）、`ob_fine_patch.py`、`ob_fine_validate.py`、`ob_fine_hour_diag.py` |
| `okx_orderbook/` | OKX 订单簿实验模块（未发布标准数据，仅保留研究代码） |

## 文档

- [`DATA_ACCESS.md`](DATA_ACCESS.md) — **取数总入口**：每种数据的覆盖/文件/schema/获取方式/时间对齐/常见坑/生产端
- [`DATA_SPEC.md`](DATA_SPEC.md) — L0/L1/L2 命名、载体选择、半衰期约束、`quant_core.data` 消费规范
- [`DATA_STATUS.md`](DATA_STATUS.md) — 1m K 线逐标的覆盖状态（每日自动生成，勿手改）
- [`features/docs/feature_spec.md`](features/docs/feature_spec.md) — 订单簿特征公式级口径
- [`orderbook/docs/orderbook_lessons.md`](orderbook/docs/orderbook_lessons.md) / [`binance_vision/docs/binance_vision_lessons.md`](binance_vision/docs/binance_vision_lessons.md) — 踩坑与决策史

## 生产与更新

- **每日自动**：只有 1m K 线 `vision-base`（`.github/workflows/vision-daily.yml`，UTC 06:17，
  补 UTC 昨天并更新当年文件；漏跑会自动补齐，目标日 404 跳过不算失败）。
- **按需/手动**：1s 现货（`PROJECTS["vision1s"]`）、订单簿快照与特征（`run_orderbook.py` →
  `merge_run.py` → `run_features.py`，需 `CHD_API_KEY`）、1s LOB 特征（`obfine1s*` 系列）、
  PF 链上成交（`PROJECTS["pfchain"]`，需 `PF_API_KEY` / `PF_RPC_URLS`）。入口与命令见
  [`DATA_ACCESS.md`](DATA_ACCESS.md) §8。
- 凭据走环境变量或 Kaggle Secrets（`GH_TOKEN` / `CHD_API_KEY` / `KAGGLE_USERNAME` /
  `KAGGLE_KEY` / `PF_API_KEY` / `PF_RPC_URLS`），代码里不留密钥。

## 常用生产命令

```bash
# 1m K 线每日增量 / 回填 / 体检
python binance_vision/pipeline_daily.py update
python binance_vision/pipeline_daily.py backfill --start 2020-01-01
python binance_vision/pipeline_daily.py audit

# 1s 现货 K 线（Kaggle 入口；本地冒烟/增量/回填见脚本 docstring）
python binance_vision/pipeline_1s.py smoke
python binance_vision/pipeline_1s.py update --publish

# 1m 订单簿快照重建（本地单日/区间）
python orderbook/pipeline.py --date 2026-10-12
python orderbook/pipeline.py --start-date 2025-06-01 --end-date 2025-06-30 --download r2

# 1m 订单簿特征（单月 L1 -> 全窗口滚动）
python features/ob_features.py --band 'orderbook/data/2026-09-*/*_minute_band.parquet' \
    --mid 'orderbook/data/2026-09-*/*_minute_band_mid.parquet' --out /tmp/l1.parquet
python features/build_ob_dataset.py --fut '/tmp/l1_futures_*.parquet' \
    --spot '/tmp/l1_spot_*.parquet' --out-dir /tmp/ob

# PF 链上成交（Kaggle 入口 pfdata.daily；本地回填编排）
python tools/pf_backfill.py
```

订单簿重建模式默认 **dense**（零 caveat 参照实现）；`pipeline.py` / `build_minute_snapshots.py`
的 `--mode sparse` 可省内存/提速（自动回退 dense，产物一致）。在 Kaggle 上跑订单簿的完整
步骤见 `orderbook/docs/kaggle_runbook.md`。`run_all_cloud.sh` 可一键串起 1m K 线与订单簿
历史整段重建（断点续传，需 `CHD_API_KEY`；日常增量不需要跑它）。

## 测试

```bash
python -m pytest -q
```

全仓约 45 个用例、10s 内跑完；联网的手动脚本（`orderbook/test_download.py`、
`orderbook/bench_r2_speed.py`）不参与收集。

数据默认落在各模块自己的 `data/` 目录（已在 `.gitignore` 中忽略，不入库）。项目依赖见
根目录 `requirements.txt`（`polars`、`zstandard`、`requests`）。
