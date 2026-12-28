"""Kaggle 入口：1s 细粒度盘口特征表（逐月）→ Kaggle Dataset byh850515/ob-fine-1s。

由 bn_bt/kaggle_launcher.py 的 PROJECTS["obfine1s"] 调用（entry 指向本模块 main）。
放在仓库顶层（同 pipeline_1s_run.py），bootstrap 把 bn_hisdata 根加入 sys.path 后
直接 import。

流程
----
  CryptoHFTData R2 逐小时拉原始 L2 事件流（/tmp 缓存，用完即删）
  → ob_fine.process_hour：1s sparse 重建 → ±band + mid → sigma → vol8 分箱 → L1
  → 月度拼接去重 → 连续 1s reindex → L2
  → {FEATSET}_{SYMBOL}_1s_{MONTH}.parquet（91 列，主键 close_time 右闭）
  → seeding 线上 Dataset 现有月度文件（失败拒绝发布）→ kaggle datasets version

环境变量：
  SYMBOL       默认 BTCUSDT
  EXCHANGE     默认 binance_futures
  MONTH        YYYY-MM（UTC），默认 2026-09
  MONTHS       逗号分隔的多个月份（如 2026-11,2026-12），逐月顺序执行并增量发布
  BAND         默认 0.003（±0.3% 窄带）
  MAX_HOURS    0=整月（默认）；>0 只处理前 N 小时（smoke，强制不发布）
  END_DATE     YYYY-MM-DD（UTC）：把月内天数截到最后完整日，支持月中增量发布
  FEATSET      默认 ob_v8
  KEEP_EXISTING 1（默认）= 发布前把线上现有月度文件拉回 staging，失败拒绝发布
  PUBLISH      1=发布/更新 Dataset（默认 1；MAX_HOURS>0 时强制 0）
  WORKERS      并行进程数，默认 1（串行原路径）；>1 时按连续小时分块并行
  RECOVER_FROM 逗号分隔的 kernel slug，汇总它们的 *_1s_*.parquet 并发布（不重算）
  OUT_DIR      本地 staging 目录（默认 /kaggle/working/ob_fine）
  CHD_API_KEY  CryptoHFTData R2 凭据（launcher 注入）
"""
from __future__ import annotations

import json
import multiprocessing as mp
import os
import re
import subprocess
import sys
import time
from datetime import date as ddate
from datetime import datetime, timedelta, timezone
from pathlib import Path

# Kaggle CPU 通常 4 核：多进程时限制每进程 polars 线程数，避免抢核
_WORKERS = int(os.environ.get("WORKERS", "1"))
if _WORKERS > 1 and "POLARS_MAX_THREADS" not in os.environ:
    os.environ["POLARS_MAX_THREADS"] = str(max(1, 4 // _WORKERS))

import polars as pl  # noqa: E402

HERE = Path(__file__).resolve().parent
for _p in (str(HERE), str(HERE / "orderbook"), str(HERE / "features")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import ob_fine as ofine  # noqa: E402
from download_orderbook_s3 import get_credentials  # noqa: E402
from s3lite import S3LiteClient, S3LiteError  # noqa: E402

RAW_DIR = Path("/tmp/obfine_raw")
ZST_CUTOVER = "2026-08-19"
REQUIRED_COLS = ["side", "price", "quantity", "event_time", "event_type"]
DATASET = os.environ.get("OB_FINE_DATASET", "byh850515/ob-fine-1s")
STEP_MS = ofine.STEP_MS
T0 = time.time()


def log(msg: str) -> None:
    print(f"[{time.time() - T0:7.1f}s] {msg}", flush=True)


# ---------------------------------------------------------------- R2 下载
def make_client(api_key: str):
    cr = get_credentials(api_key)
    cl = S3LiteClient(endpoint=cr["endpoint"],
                      access_key_id=cr["credentials"]["access_key_id"],
                      secret_access_key=cr["credentials"]["secret_access_key"],
                      session_token=cr["credentials"].get("session_token"),
                      region=cr.get("region") or "auto",
                      max_pool_connections=8, timeout=600, max_attempts=3)
    return cl, cr["bucket"]


def _iter_body(body, size: int = 1 << 20):
    while True:
        chunk = body.read(size)
        if not chunk:
            return
        yield chunk


def _save_body(body, dst: Path) -> None:
    part = dst.with_name(dst.name + ".part")
    it = _iter_body(body)
    first = next(it, b"")
    if not first:
        raise RuntimeError("空响应体")
    with open(part, "wb") as f:
        if first[:4] == b"\x28\xb5\x2f\xfd":
            import zstandard as zstd
            w = zstd.ZstdDecompressor().stream_writer(f, closefd=False)
            try:
                w.write(first)
                for c in it:
                    w.write(c)
            finally:
                w.close()
        else:
            f.write(first)
            for c in it:
                f.write(c)
    part.replace(dst)


def fetch_hour(cl, bucket: str, day: str, hour: int,
               exchange: str, symbol: str) -> Path | None:
    dst = RAW_DIR / day / f"{hour:02d}.parquet"
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.exists() and dst.stat().st_size > 0:
        return dst
    suffixes = (".parquet", ".parquet.zst") if day >= ZST_CUTOVER \
        else (".parquet.zst", ".parquet")
    stem = f"{exchange}/{day}/{hour:02d}/{symbol}_orderbook"
    for suffix in suffixes:
        try:
            resp = cl.get_object(Bucket=bucket, Key=stem + suffix)
        except S3LiteError as e:
            code = e.response.get("Error", {}).get("Code", "")
            status = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if code in ("NoSuchKey", "404", "NotFound") or status == 404:
                continue
            log(f"[err] {day} {hour:02d}: {code or str(e)[:60]}")
            return None
        try:
            _save_body(resp["Body"], dst)
        finally:
            resp["Body"].close()
        return dst
    return None


def drop(p: Path) -> None:
    try:
        p.unlink()
    except OSError:
        pass
    try:
        p.parent.rmdir()
    except OSError:
        pass


# ---------------------------------------------------------------- 多进程分块
def _prev_slot(day_iso: str, hour: int) -> tuple[str, int]:
    """返回该小时的前一个小时 (day_iso, hour)，用于 sigma 跨块 warmup。"""
    if hour > 0:
        return (day_iso, hour - 1)
    return ((ddate.fromisoformat(day_iso) - timedelta(days=1)).isoformat(), 23)


def _hour_start_ms(day_iso: str, hour: int) -> int:
    return int(datetime.fromisoformat(day_iso).replace(
        hour=hour, minute=0, second=0, microsecond=0,
        tzinfo=timezone.utc).timestamp() * 1000)


def _process_chunk(args: tuple) -> dict:
    """处理一段连续小时，产出该块的 L1 parquet（spawn 子进程入口）。"""
    (chunk_id, slots, warmup, band, symbol, exchange, api_key,
     out_dir, profile) = args
    t_start = time.time()
    cl, bucket_name = make_client(api_key)
    t_cli = time.time()
    l1_frames: list[pl.DataFrame] = []
    hist_mid: list[dict] = []
    done = miss = fallback_n = 0
    rows_mid = rows_band = rows_agg = 0

    # 块首小时需要前 30 分钟的 mid 作为 sigma 历史；多算前一小时的 mid 即可
    # （mid 不依赖 hist_mid，取尾部 32 分钟与串行路径逐位等价）。
    if warmup is not None:
        cut = _hour_start_ms(*slots[0]) - 32 * 60_000
        wd, wh = warmup
        p = fetch_hour(cl, bucket_name, wd, wh, exchange, symbol)
        if p is not None:
            try:
                df_raw = pl.read_parquet(p, columns=REQUIRED_COLS)
                res = ofine.process_hour(df_raw, band=band, hist_mid=[],
                                         hour_start_ms=_hour_start_ms(wd, wh))
                del df_raw
            finally:
                drop(p)
            hist_mid = [r for r in res["mid"].to_dicts() if r["bucket"] >= cut]
            del res

    for day_iso, hour in slots:
        if time.time() - t_cli > 1500:
            cl, bucket_name = make_client(api_key)
            t_cli = time.time()
        p = fetch_hour(cl, bucket_name, day_iso, hour, exchange, symbol)
        if p is None:
            miss += 1
            continue
        try:
            df_raw = pl.read_parquet(p, columns=REQUIRED_COLS)
            res = ofine.process_hour(df_raw, band=band, hist_mid=hist_mid,
                                     profile=profile,
                                     hour_start_ms=_hour_start_ms(day_iso, hour))
            del df_raw
        finally:
            drop(p)
        if res["l1"].height == 0:
            continue
        l1_frames.append(res["l1"])
        hist_mid.extend(res["mid"].to_dicts())
        cut = _hour_start_ms(day_iso, hour) + 3_600_000 - 32 * 60_000
        hist_mid = [r for r in hist_mid if r["bucket"] >= cut]
        done += 1
        fallback_n += int(res["fallback"])
        rows_mid += res["mid_rows"]
        rows_band += res["band_rows"]
        rows_agg += res["agg_rows"]
        log(f"[w{chunk_id}] {day_iso} {hour:02d} done={done}/{len(slots)} "
            f"missing={miss} fallback={fallback_n} rec={res['t_rec']}s "
            f"band={res['t_band']}s agg={res['t_agg']}s "
            f"total={res['t_total']}s wt={time.time() - t_start:.0f}s")
        if profile and res["timings"]:
            log(f"    PROFILE w{chunk_id} {day_iso} {hour:02d}: {res['timings']}")

    if not l1_frames:
        raise RuntimeError(f"chunk {chunk_id} 没有产出 L1（missing={miss}）")
    cdir = Path(out_dir) / "chunks"
    cdir.mkdir(parents=True, exist_ok=True)
    cpath = cdir / f"chunk_{chunk_id:02d}.parquet"
    l1 = pl.concat(l1_frames, how="vertical_relaxed")
    del l1_frames
    l1.write_parquet(cpath, compression="zstd", compression_level=3)
    return {"chunk": chunk_id, "hours": done, "missing": miss,
            "fallback": fallback_n, "rows_mid": rows_mid,
            "rows_band": rows_band, "rows_agg": rows_agg,
            "l1_rows": l1.height, "path": str(cpath),
            "wall_s": round(time.time() - t_start, 1)}


def _run_parallel(slots: list[tuple[str, int]], workers: int, band: float,
                  symbol: str, exchange: str, api_key: str,
                  out_dir: Path, profile: bool) -> tuple[list[pl.DataFrame], dict]:
    """按连续小时切块并行处理，返回汇总的 L1 帧与计数。"""
    n = len(slots)
    n_chunks = max(workers, min(workers * 2, n))
    chunk_size = (n + n_chunks - 1) // n_chunks
    plan = []
    for i in range(0, n, chunk_size):
        part = slots[i:i + chunk_size]
        warmup = None if i == 0 else _prev_slot(*part[0])
        plan.append((len(plan), part, warmup, band, symbol, exchange,
                     api_key, str(out_dir), profile))
    log(f"parallel workers={workers} chunks={len(plan)} "
        f"sizes={[len(p[1]) for p in plan]}")
    # Kaggle script kernel 由 nbconvert/ipynb 执行，spawn 重导入 __main__ 会丢函数；
    # fork 前尚未做过任何 polars 计算，安全继承父进程的模块与函数。
    ctx_name = "fork" if "fork" in mp.get_all_start_methods() else "spawn"
    with mp.get_context(ctx_name).Pool(processes=workers) as pool:
        summaries = pool.map(_process_chunk, plan)
    for s in summaries:
        log(f"[chunk {s['chunk']}] hours={s['hours']} missing={s['missing']} "
            f"fallback={s['fallback']} l1_rows={s['l1_rows']:,} "
            f"wall={s['wall_s']}s")
    frames = [pl.read_parquet(s["path"]) for s in summaries]
    # 清掉中间 chunk 文件，避免 datasets version 把 ~600MB 重复上传
    for s in summaries:
        Path(s["path"]).unlink(missing_ok=True)
    try:
        (Path(out_dir) / "chunks").rmdir()
    except OSError:
        pass
    counter = {k: sum(s[k] for s in summaries)
               for k in ("hours", "missing", "fallback", "rows_mid",
                         "rows_band", "rows_agg")}
    return frames, counter


# ---------------------------------------------------------------- Dataset 发布
def _list_existing_files(dataset: str) -> list[str] | None:
    """列出线上 Dataset 的 parquet 文件名；Dataset 不存在返回 []，列不出来返回 None。"""
    r = None
    out = ""
    for cmd in (["kaggle", "datasets", "files", "-d", dataset],
                ["kaggle", "datasets", "files", dataset]):
        r = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8",
                           errors="replace", timeout=180)
        out = ((r.stdout or "") + "\n" + (r.stderr or "")).strip()
        names = []
        for ln in (r.stdout or "").splitlines():
            m = re.match(r"^\s*([A-Za-z0-9_.-]+\.parquet)\s", ln)
            if m:
                names.append(m.group(1))
        if names:
            return sorted(set(names))
        if r.returncode == 0:
            return []
        low = out.lower()
        if "404" in out or "not found" in low or "403" in out or "forbidden" in low \
                or "don't have access" in low:
            return []
    log(f"[seed] 列出 Dataset 文件失败 rc={r.returncode if r else '?'}: {out[-300:]}")
    return None


def _seed_existing(out_dir: Path, dataset: str) -> bool:
    """把线上 Dataset 现有月度文件逐个拉回 staging（单文件 -f 下载，幂等）。

    返回 True 表示 staging 已包含线上全部文件（或线上尚不存在）；False 表示有文件没拉下来。
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    names = _list_existing_files(dataset)
    if names is None:
        log("[seed] 无法确认线上 Dataset 文件列表，seeding 失败")
        return False
    if not names:
        log("[seed] 线上 Dataset 尚无 parquet，按首次发布处理")
        return True
    failed = []
    for name in names:
        dest = out_dir / name
        if dest.exists() and dest.stat().st_size > 0:
            continue
        r = subprocess.run(
            ["kaggle", "datasets", "download", "-d", dataset, "-f", name,
             "-p", str(out_dir), "--unzip", "-q"],
            capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=1800,
        )
        if r.returncode != 0 or not dest.exists() or dest.stat().st_size == 0:
            failed.append(name)
            log(f"[seed] 下载 {name} 失败 rc={r.returncode}: "
                f"{((r.stdout or '') + (r.stderr or ''))[-200:]}")
    log(f"[seed] 现有月度文件 {len(names) - len(failed)}/{len(names)} 个就绪")
    return not failed


def write_metadata(out_dir: Path, files: list[Path], dataset: str = DATASET) -> Path:
    # Kaggle Dataset title 限制 6~50 字符（2026-12-25 首月发布因 53 字符踩坑）
    title = "Binance 1s Orderbook Features (ob_v8)"
    assert 6 <= len(title) <= 50, len(title)
    meta = {
        "id": dataset,
        "title": title,
        "licenses": [{"name": "CC0-1.0"}],
        "resources": [
            {"path": p.name,
             "description": (
                 f"{p.stem}: UTC Int64 ms close_time (bucket+1000, right-closed); "
                 "91 cols = close_time + 90 ob_* features (same formulas as 1m ob_v8 "
                 "futures block); half_life_sec=10; max_horizon_min=5 (H=3/5min only); "
                 "1s reindexed grid, missing second -> ob_mid=null & ob_missing=1")}
            for p in files
        ],
    }
    mp = out_dir / "dataset-metadata.json"
    mp.write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
    return mp


def publish_dataset(out_dir: Path, files: list[Path], dataset: str = DATASET,
                    message: str = "") -> None:
    """创建或更新公开 Kaggle Dataset（parquet 保持原样，不转 CSV）。"""
    write_metadata(out_dir, files, dataset)
    exists = _list_existing_files(dataset)
    # 首次发布直接 create：先跑 version 会把 ~600MB 无谓地上传两遍
    if exists == []:
        r = subprocess.run(["kaggle", "datasets", "create", "-p", str(out_dir), "-u"],
                           capture_output=True, text=True, encoding="utf-8", errors="replace")
        out = (r.stdout + "\n" + r.stderr).strip()
        if r.returncode == 0:
            log(f"[kaggle] create OK: {dataset}")
            return
        raise SystemExit(f"kaggle datasets create failed rc={r.returncode}: {out[-800:]}")
    if exists is None:
        raise SystemExit("无法确认 Dataset 状态，拒绝发布")
    cmd = ["kaggle", "datasets", "version", "-p", str(out_dir), "-m",
           message or f"update {datetime.now(timezone.utc).date()}"]
    r = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8",
                       errors="replace")
    out = (r.stdout + "\n" + r.stderr).strip()
    if r.returncode == 0:
        log(f"[kaggle] version OK: {dataset}")
        return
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


# ---------------------------------------------------------------- 审计
def audit_feat(feat: pl.DataFrame) -> tuple[list[str], dict]:
    errs = []
    ct = feat["close_time"]
    if not ct.is_sorted():
        errs.append("close_time not sorted")
    if ct.n_unique() != feat.height:
        errs.append("duplicate close_time")
    diffs = ct.diff().drop_nulls().unique().to_list()
    if diffs != [STEP_MS]:
        errs.append(f"close_time diffs != [{STEP_MS}]: {diffs[:5]}")
    need = {"close_time", "ob_mid", "ob_missing", "ob_ret_1m_bps",
            "ob_sigma_bps", "ob_vol_bucket", "ob_obi_total"}
    miss = sorted(need - set(feat.columns))
    if miss:
        errs.append(f"missing columns: {miss}")
    if feat.width != 91:
        errs.append(f"expected 91 cols, got {feat.width}")
    if "ob_missing" in feat.columns:
        mismatch = (feat["ob_mid"].is_null() != (feat["ob_missing"] == 1)).sum()
        if mismatch:
            errs.append(f"ob_mid/ob_missing mismatch rows={int(mismatch)}")
    nulls = {c: int(v) for c, v in feat.null_count().to_dicts()[0].items() if v}
    info = {
        "rows": feat.height, "cols": feat.width,
        "first_close_time": int(ct.min()), "last_close_time": int(ct.max()),
        "missing_seconds": int(feat["ob_missing"].sum()) if "ob_missing" in feat.columns else None,
        "null_cols": len(nulls),
        "nulls_sample": dict(sorted(nulls.items(), key=lambda kv: -kv[1])[:8]),
    }
    return errs, info


# ---------------------------------------------------------------- 主流程
def _main_single() -> int:
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass
    api_key = os.environ.get("CHD_API_KEY", "")
    symbol = os.environ.get("SYMBOL", "BTCUSDT")
    exchange = os.environ.get("EXCHANGE", "binance_futures")
    month = os.environ.get("MONTH", "2026-09")
    band = float(os.environ.get("BAND", "0.003"))
    max_hours = int(os.environ.get("MAX_HOURS", "0"))
    featset = os.environ.get("FEATSET", "ob_v8")
    keep_existing = os.environ.get("KEEP_EXISTING", "1") == "1"
    publish = os.environ.get("PUBLISH", "1") == "1"
    profile = os.environ.get("PROFILE", "0") == "1"
    workers = max(1, _WORKERS)
    out_dir = Path(os.environ.get("OUT_DIR", "/kaggle/working/ob_fine"))
    recover_from = os.environ.get("RECOVER_FROM", "").strip()
    if max_hours > 0 and publish:
        log(f"MAX_HOURS={max_hours} 是 smoke 模式，强制不发布（PUBLISH=1 被忽略）")
        publish = False

    y, m = (int(x) for x in month.split("-"))
    a = ddate(y, m, 1)
    b = ddate(y + (m == 12), m % 12 + 1, 1)
    end_date = os.environ.get("END_DATE", "").strip()
    if end_date:
        last = ddate.fromisoformat(end_date)
        b = min(b - timedelta(days=1), last) + timedelta(days=1)
        if b <= a:
            raise SystemExit(f"END_DATE={end_date} 超出 {month} 范围")
    days = [a + timedelta(days=i) for i in range((b - a).days)]
    total_hours = len(days) * 24
    fname = f"{featset}_{symbol}_1s_{month}.parquet"
    log(f"ob_fine {exchange} {symbol} {month} days={len(days)} "
        f"({days[0]}..{days[-1]}) band={band} "
        f"max_hours={max_hours or 'all'} publish={publish} keep_existing={keep_existing} "
        f"workers={workers} polars_threads={os.environ.get('POLARS_MAX_THREADS', 'auto')} "
        f"out={out_dir} dataset={DATASET} file={fname}"
        + (f" RECOVER_FROM={recover_from}" if recover_from else ""))

    if recover_from:
        # 复活/汇总发布路径：从一个或多个 kernel output 只拉回 *_1s_*.parquet，
        # 避免为一次发布失误重跑数小时，也避免多 kernel 同时 version 同一 Dataset。
        slugs = [s.strip() for s in recover_from.split(",") if s.strip()]
        out_dir.mkdir(parents=True, exist_ok=True)
        pattern = re.escape(f"{featset}_{symbol}_1s_") + r".*\.parquet"
        for slug in slugs:
            before = {p.name for p in out_dir.glob("*_1s_*.parquet")}
            r = subprocess.run(
                ["kaggle", "kernels", "output", slug,
                 "--file-pattern", pattern, "-p", str(out_dir), "-q"],
                capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=1800)
            out = ((r.stdout or "") + "\n" + (r.stderr or "")).strip()
            # kaggle kernels output 可能落在 out_dir 子目录，统一提到顶层
            for p in list(out_dir.rglob("*_1s_*.parquet")):
                if p.parent != out_dir:
                    p.replace(out_dir / p.name)
            got = sorted({p.name for p in out_dir.glob("*_1s_*.parquet")} - before)
            if r.returncode != 0 or not got:
                log(f"ERROR 拉回 {slug} output 失败 rc={r.returncode}: {out[-600:]}")
                return 1
            # kaggle kernels output 会顺带下回 <slug>.log / __results__.html，不能进 Dataset
            for extra in list(out_dir.rglob("*.log")) + list(out_dir.rglob("__results__.html")):
                extra.unlink()
            for name in got:
                dest = out_dir / name
                info = pl.scan_parquet(dest).select(
                    pl.len().alias("rows"),
                    pl.lit(len(pl.scan_parquet(dest).collect_schema())).alias("cols")
                ).collect().to_dicts()[0]
                log(f"[{slug}] 拉回 {name}: {dest.stat().st_size / 1e6:.1f} MB, "
                    f"rows={info['rows']:,}, cols={info['cols']}")
                if info["cols"] != 91:
                    log(f"ERROR {name} 列数不是 91，拒绝发布")
                    return 1
        if keep_existing and not _seed_existing(out_dir, DATASET):
            log("ERROR 线上现有月度文件未全部拉回 staging，拒绝发布")
            return 1
        files = sorted(out_dir.glob("*_1s_*.parquet"))
        if not files:
            log("ERROR staging 没有 parquet，拒绝发布")
            return 1
        publish_dataset(out_dir, files, DATASET,
                        f"ob-fine-1s {featset} {symbol}: {len(files)} monthly files")
        log("DONE")
        return 0

    if not api_key:
        raise SystemExit("缺 CHD_API_KEY（.codebuddy/settings.json → launcher 注入）")

    slots = [(day.isoformat(), hour) for day in days for hour in range(24)]
    if max_hours > 0:
        slots = slots[:max_hours]
    l1_frames: list[pl.DataFrame] = []
    done = miss = fallback_n = 0
    rows_mid = rows_band = rows_agg = 0

    if workers > 1:
        l1_frames, c = _run_parallel(slots, workers, band, symbol, exchange,
                                     api_key, out_dir, profile)
        done, miss, fallback_n = c["hours"], c["missing"], c["fallback"]
        rows_mid, rows_band, rows_agg = c["rows_mid"], c["rows_band"], c["rows_agg"]
    else:
        cl, bucket_name = make_client(api_key)
        t_cli = time.time()
        hist_mid: list[dict] = []
        for day_iso, hour in slots:
            day = ddate.fromisoformat(day_iso)
            if time.time() - t_cli > 1500:
                log("刷新 R2 凭据")
                cl, bucket_name = make_client(api_key)
                t_cli = time.time()
            p = fetch_hour(cl, bucket_name, day_iso, hour, exchange, symbol)
            if p is None:
                miss += 1
                continue
            hour_start = _hour_start_ms(day_iso, hour)
            try:
                df_raw = pl.read_parquet(p, columns=REQUIRED_COLS)
                res = ofine.process_hour(df_raw, band=band, hist_mid=hist_mid,
                                         profile=profile,
                                         hour_start_ms=hour_start)
                del df_raw
            finally:
                drop(p)
            if res["l1"].height == 0:
                continue
            l1_frames.append(res["l1"])
            hour_mid = res["mid"]
            hist_mid.extend(hour_mid.to_dicts())
            # 下一小时只需要前 30 分钟历史（窗口 30m），留 32 分钟余量
            cut = hour_start + 3_600_000 - 32 * 60_000
            hist_mid = [r for r in hist_mid if r["bucket"] >= cut]
            done += 1
            fallback_n += int(res["fallback"])
            rows_mid += res["mid_rows"]
            rows_band += res["band_rows"]
            rows_agg += res["agg_rows"]
            log(f"[{done:03d}] {day} {hour:02d} fallback={int(res['fallback'])} "
                f"band_rows={res['band_rows']:,} mid_rows={res['mid_rows']:,} "
                f"agg_rows={res['agg_rows']:,} "
                f"rec={res['t_rec']}s band={res['t_band']}s agg={res['t_agg']}s "
                f"total={res['t_total']}s elapsed={time.time() - T0:.0f}s")
            if profile and res["timings"]:
                log(f"    PROFILE {day} {hour:02d}: {res['timings']}")
            if done % 24 == 0:
                log(f"progress {done}/{total_hours} hours, missing={miss}, "
                    f"fallback={fallback_n}, l1_rows={sum(f.height for f in l1_frames):,}, "
                    f"band_rows={rows_band:,}, agg_rows={rows_agg:,}")

    if not l1_frames:
        raise SystemExit(f"没取到任何事件流数据（missing={miss}）")
    log(f"hours done={done} missing={miss} fallback={fallback_n} "
        f"l1_rows={sum(f.height for f in l1_frames):,}")

    log("assemble month (concat -> reindex 1s -> L2) ...")
    feat = ofine.assemble_month(l1_frames)
    del l1_frames
    errs, info = audit_feat(feat)
    log(f"AUDIT rows={info['rows']:,} cols={info['cols']} "
        f"first={info['first_close_time']} last={info['last_close_time']} "
        f"missing_seconds={info['missing_seconds']} null_cols={info['null_cols']}")
    log(f"AUDIT nulls_sample={info['nulls_sample']}")
    if errs:
        log(f"AUDIT FAILED: {errs}")
        return 1
    log("AUDIT OK")

    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / fname
    tmp = out_path.with_name(out_path.name + ".part")
    feat.write_parquet(tmp, compression="zstd", compression_level=3)
    tmp.replace(out_path)
    size_mb = out_path.stat().st_size / 1e6
    log(f"wrote {out_path}: {feat.height:,} rows x {feat.width} cols, {size_mb:.1f} MB")

    if not publish:
        log("PUBLISH=0，跳过 Dataset 发布")
        log("DONE")
        return 0
    if keep_existing and not _seed_existing(out_dir, DATASET):
        log("ERROR 线上现有月度文件未全部拉回 staging，拒绝发布（否则新版本会覆盖丢失其它月份）；"
            "确认要全量重建请设 KEEP_EXISTING=0")
        return 1
    files = sorted(out_dir.glob(f"*_1s_*.parquet"))
    if not files:
        log("ERROR staging 没有 parquet，拒绝发布")
        return 1
    publish_dataset(out_dir, files, DATASET,
                    f"ob-fine-1s {featset} {symbol} {month} ({feat.height:,} rows, "
                    f"{size_mb:.1f} MB)")
    log("DONE")
    return 0


def main() -> int:
    """入口：Kaggle bootstrap 以 importlib.import_module(entry).main() 调用，
    所以多月循环必须放在 main() 里，不能写在 __main__ 块。"""
    months = [x.strip() for x in os.environ.get("MONTHS", "").split(",") if x.strip()]
    if len(months) <= 1:
        return _main_single()
    for i, m in enumerate(months, 1):
        os.environ["MONTH"] = m
        log(f"=== MONTHS batch {i}/{len(months)}: {m} ===")
        try:
            r = _main_single()
        except SystemExit as e:
            r = int(e.code or 0)
        if r != 0:
            log(f"MONTH {m} FAILED rc={r}，停止后续月份")
            return r
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
