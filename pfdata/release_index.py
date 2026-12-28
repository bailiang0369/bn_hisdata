"""PF 链上数据 Release 索引：兼容新月度文件与历史每日 tag（只读）。

新格式（Phase 2 起）：固定 tag ``pf-chain-v1``，资产
``pf_chain_{YYYY-MM}.parquet`` + ``meta_{YYYY-MM}.json``，当月每日覆盖上传、跨月冻结；
``meta_{YYYY-MM}.json`` 的 ``days[day]`` 保存逐日完整性凭证。
旧格式：``data-YYYY-MM-DD`` tag，资产 ``pf_chain_{day}.parquet`` + ``meta_{day}.json``，
历史 tag 只读保留，不删不改。

消费端调用 ``prepare_day_assets`` 后，拿到的始终是逐日文件
``TMP/pf_chain_{day}.parquet`` 与 ``TMP/meta_{day}.json``，下游读取代码不用改。
"""
from __future__ import annotations

import datetime as dt
import json
import os
from pathlib import Path

MONTHLY_TAG = os.environ.get('PF_TAG', 'pf-chain-v1')
DAY = 86400


def month_of(day: str) -> str:
    return day[:7]


def monthly_parquet_name(day: str) -> str:
    return f'pf_chain_{month_of(day)}.parquet'


def monthly_meta_name(day: str) -> str:
    return f'meta_{month_of(day)}.json'


def day_bounds(day: str) -> tuple[int, int]:
    d0 = int(dt.datetime.strptime(day, '%Y-%m-%d').replace(tzinfo=dt.timezone.utc).timestamp())
    return d0, d0 + DAY


def index_releases(releases: list[dict], days: list[str],
                   monthly_tag: str = MONTHLY_TAG) -> tuple[dict, dict]:
    """从 GitHub releases 列表提取 (daily_assets, monthly_assets)。

    ``daily_assets[day] = {asset_name: url}``（仅 data-YYYY-MM-DD tag）
    ``monthly_assets[month] = {asset_name: url}``（固定月度 tag）
    """
    day_set = set(days)
    months = {month_of(d) for d in days}
    daily, monthly = {}, {}
    for rel in releases:
        tag = rel.get('tag_name', '')
        assets = {a['name']: a['browser_download_url'] for a in rel.get('assets', [])}
        if tag.startswith('data-') and tag[5:] in day_set:
            daily[tag[5:]] = assets
        elif tag == monthly_tag:
            for m in months:
                if f'pf_chain_{m}.parquet' in assets and f'meta_{m}.json' in assets:
                    monthly[m] = assets
    return daily, monthly


def prepare_day_assets(releases: list[dict], days: list[str], tmp_dir: Path | str,
                       download_fn, workers: int = 4, log=print) -> dict[str, dict[str, Path]]:
    """下载并把月度文件切成逐日 parquet/meta，返回 ``{day: {'parquet': Path, 'meta': Path}}``。

    ``download_fn(url, dest_path)`` 由调用方提供（复用其重试/超时策略）。
    月度 parquet 按 ``window`` 列切日（窗口起点是 UTC 5m 对齐秒，严格落在单日内），
    月度 meta 按 ``days[day]`` 取出并补 ``day`` 字段，格式与旧 ``meta_{day}.json`` 一致。
    缺失任一天直接抛 SystemExit，保持各消费脚本原有失败语义。
    """
    import polars as pl

    tmp = Path(tmp_dir)
    tmp.mkdir(parents=True, exist_ok=True)
    days = list(days)
    daily, monthly = index_releases(releases, days)
    missing = [d for d in days if d not in daily and month_of(d) not in monthly]
    if missing:
        raise SystemExit(f'PF 日片不完整，缺失 {len(missing)} 天: {missing[:10]}')

    from concurrent.futures import ThreadPoolExecutor, as_completed

    out: dict[str, dict[str, Path]] = {}
    monthly_parquet_cache: dict[str, Path] = {}
    jobs: dict[Path, str] = {}
    for d in days:
        if d in daily:
            for name in (f'pf_chain_{d}.parquet', f'meta_{d}.json'):
                if name not in daily[d]:
                    raise SystemExit(f'PF 日片 {d} 缺少资产 {name}')
                jobs[tmp / name] = daily[d][name]
        else:
            m = month_of(d)
            for name in (f'pf_chain_{m}.parquet', f'meta_{m}.json'):
                # 同月多天共用同一份月度文件：按目标路径去重，避免多线程同时写同一文件
                jobs[tmp / name] = monthly[m][name]
    with ThreadPoolExecutor(max_workers=max(1, workers)) as ex:
        for fut in as_completed([ex.submit(download_fn, u, p) for p, u in jobs.items()]):
            fut.result()
    for m in {month_of(d) for d in days if d not in daily}:
        monthly_parquet_cache[m] = tmp / f'pf_chain_{m}.parquet'
        log(f'  月度文件 {m} 已就绪，按日切片')

    for d in days:
        if d in daily:
            out[d] = {'parquet': tmp / f'pf_chain_{d}.parquet',
                      'meta': tmp / f'meta_{d}.json'}
            continue

        m = month_of(d)
        d0, d1 = day_bounds(d)
        day_pq = tmp / f'pf_chain_{d}.parquet'
        if not day_pq.exists():
            lf = pl.scan_parquet(monthly_parquet_cache[m])
            cols = lf.collect_schema().names()
            if 'window' in cols:
                sub = lf.filter((pl.col('window') >= d0) & (pl.col('window') < d1)).collect()
            else:
                sub = lf.filter((pl.col('ts') >= d0) & (pl.col('ts') < d1)).collect()
            sub.write_parquet(day_pq)
            log(f'  切片 {d}: {sub.height:,} 行')

        day_meta = tmp / f'meta_{d}.json'
        if not day_meta.exists():
            mj = json.load(open(tmp / f'meta_{m}.json', encoding='utf-8'))
            dm = dict((mj.get('days') or {}).get(d) or {})
            dm.setdefault('day', d)
            with open(day_meta, 'w', encoding='utf-8') as f:
                json.dump(dm, f, ensure_ascii=False)
        out[d] = {'parquet': day_pq, 'meta': day_meta}
    return out


def load_monthly_done_days(meta_bytes: bytes) -> set[str]:
    """从月度 meta JSON 取出已完成发布的日期集合。"""
    try:
        mj = json.loads(meta_bytes)
    except Exception:
        return set()
    out = set()
    for d, info in (mj.get('days') or {}).items():
        if isinstance(info, dict) and info.get('complete'):
            out.add(d)
    return out
