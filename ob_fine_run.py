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
  BAND         默认 0.003（±0.3% 窄带）
  MAX_HOURS    0=整月（默认）；>0 只处理前 N 小时（smoke，强制不发布）
  FEATSET      默认 ob_v8
  KEEP_EXISTING 1（默认）= 发布前把线上现有月度文件拉回 staging，失败拒绝发布
  PUBLISH      1=发布/更新 Dataset（默认 1；MAX_HOURS>0 时强制 0）
  OUT_DIR      本地 staging 目录（默认 /kaggle/working/ob_fine）
  CHD_API_KEY  CryptoHFTData R2 凭据（launcher 注入）
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
from datetime import date as ddate
from datetime import datetime, timedelta, timezone
from pathlib import Path

import polars as pl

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
def main() -> int:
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
    out_dir = Path(os.environ.get("OUT_DIR", "/kaggle/working/ob_fine"))
    recover_from = os.environ.get("RECOVER_FROM", "").strip()
    if max_hours > 0 and publish:
        log(f"MAX_HOURS={max_hours} 是 smoke 模式，强制不发布（PUBLISH=1 被忽略）")
        publish = False

    y, m = (int(x) for x in month.split("-"))
    a = ddate(y, m, 1)
    b = ddate(y + (m == 12), m % 12 + 1, 1)
    days = [a + timedelta(days=i) for i in range((b - a).days)]
    total_hours = len(days) * 24
    fname = f"{featset}_{symbol}_1s_{month}.parquet"
    log(f"ob_fine {exchange} {symbol} {month} days={len(days)} band={band} "
        f"max_hours={max_hours or 'all'} publish={publish} keep_existing={keep_existing} "
        f"out={out_dir} dataset={DATASET} file={fname}"
        + (f" RECOVER_FROM={recover_from}" if recover_from else ""))

    if recover_from:
        # 复活路径：数据已算好留在旧 kernel output 里，只拉回这个 parquet 并发布，
        # 避免为一次发布失误（如 metadata title 超长）重跑数小时。
        out_dir.mkdir(parents=True, exist_ok=True)
        r = subprocess.run(
            ["kaggle", "kernels", "output", recover_from,
             "--file-pattern", re.escape(fname), "-p", str(out_dir), "-q"],
            capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=1800)
        out = ((r.stdout or "") + "\n" + (r.stderr or "")).strip()
        dest = next(out_dir.rglob(fname), None)
        if r.returncode != 0 or dest is None or dest.stat().st_size == 0:
            log(f"ERROR 拉回 kernel output 失败 rc={r.returncode}: {out[-600:]}")
            return 1
        if dest.parent != out_dir:
            dest.replace(out_dir / fname)
        # kaggle kernels output 会顺带下回 <slug>.log 等内核输出附属文件，不能进 Dataset
        for extra in list(out_dir.glob("*.log")) + list(out_dir.glob("__results__.html")):
            extra.unlink()
        dest = out_dir / fname
        info = pl.scan_parquet(dest).select(
            pl.len().alias("rows"), pl.lit(len(pl.scan_parquet(dest).collect_schema())).alias("cols")
        ).collect().to_dicts()[0]
        size_mb = dest.stat().st_size / 1e6
        log(f"拉回 {fname}: {size_mb:.1f} MB, rows={info['rows']:,}, cols={info['cols']}")
        if keep_existing and not _seed_existing(out_dir, DATASET):
            log("ERROR 线上现有月度文件未全部拉回 staging，拒绝发布")
            return 1
        files = sorted(out_dir.glob("*_1s_*.parquet"))
        if not files:
            log("ERROR staging 没有 parquet，拒绝发布")
            return 1
        publish_dataset(out_dir, files, DATASET,
                        f"ob-fine-1s {featset} {symbol} {month} ({size_mb:.1f} MB)")
        log("DONE")
        return 0

    if not api_key:
        raise SystemExit("缺 CHD_API_KEY（.codebuddy/settings.json → launcher 注入）")

    cl, bucket_name = make_client(api_key)
    t_cli = time.time()
    l1_frames: list[pl.DataFrame] = []
    hist_mid: list[dict] = []
    done = miss = fallback_n = 0
    rows_mid = rows_band = rows_agg = 0

    for day in days:
        if max_hours and done >= max_hours:
            break
        for hour in range(24):
            if max_hours and done >= max_hours:
                break
            if time.time() - t_cli > 1500:
                log("刷新 R2 凭据")
                cl, bucket_name = make_client(api_key)
                t_cli = time.time()
            p = fetch_hour(cl, bucket_name, day.isoformat(), hour, exchange, symbol)
            if p is None:
                miss += 1
                continue
            try:
                df_raw = pl.read_parquet(p, columns=REQUIRED_COLS)
                res = ofine.process_hour(df_raw, band=band, hist_mid=hist_mid,
                                         profile=profile)
                del df_raw
            finally:
                drop(p)
            if res["l1"].height == 0:
                continue
            l1_frames.append(res["l1"])
            hour_mid = res["mid"]
            hist_mid.extend(hour_mid.to_dicts())
            hour_start = int(datetime(day.year, day.month, day.day, hour,
                                      tzinfo=timezone.utc).timestamp() * 1000)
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


if __name__ == "__main__":
    raise SystemExit(main())
