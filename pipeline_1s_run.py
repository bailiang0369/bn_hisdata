"""Kaggle 入口：币安现货 1s K 线 L1 标准化 + 发布公开 Kaggle Dataset。

由 bn_bt/kaggle_launcher.py 的 PROJECTS["vision1s"] 调用（entry 指向本模块 main）。
放在仓库顶层而非 binance_vision/ 下，避免与 Kaggle 环境预装的
`binance_vision` PyPI 包发生命名空间冲突。

环境变量：
  SYMBOLS      逗号分隔，默认 BTCUSDT,ETHUSDT
  START_DATE   backfill 起始日；为空则只做 update（默认 UTC 昨天）
  END_DATE     backfill 结束日（默认 UTC 昨天）
  DATE         update 指定日（可选）
  KEEP_EXISTING 1（默认）= 发布前先把线上 Dataset 现有年度文件拉回 staging；
               拉取失败则拒绝发布（Kaggle Dataset version 是整包替换，缺文件会覆盖丢年份）。
               0 = 全量重建（2017-08 起重新构建全部年份），不走 seeding。
  PUBLISH      1 = 发布/更新 Dataset（默认 1）
  OUT_DIR      本地 staging 目录（Kaggle 默认 /kaggle/working/vision_1s）
"""
from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "binance_vision"))
import pipeline_1s as p  # noqa: E402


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
    p.log(f"[seed] 列出 Dataset 文件失败 rc={r.returncode if r else '?'}: {out[-300:]}")
    return None


def _seed_existing(out_dir: Path, dataset: str) -> bool:
    """把线上 Dataset 现有年度文件逐个拉回 staging（单文件 -f 下载，幂等）。

    返回 True 表示 staging 已包含线上全部文件（或线上尚不存在）；False 表示有文件没拉下来。
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    names = _list_existing_files(dataset)
    if names is None:
        p.log("[seed] 无法确认线上 Dataset 文件列表，seeding 失败")
        return False
    if not names:
        p.log("[seed] 线上 Dataset 尚无 parquet，按首次发布处理")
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
            p.log(f"[seed] 下载 {name} 失败 rc={r.returncode}: "
                  f"{((r.stdout or '') + (r.stderr or ''))[-200:]}")
    p.log(f"[seed] 现有年度文件 {len(names) - len(failed)}/{len(names)} 个就绪")
    return not failed


def main() -> int:
    symbols = [s.strip() for s in os.environ.get("SYMBOLS", "BTCUSDT,ETHUSDT").split(",")
               if s.strip()]
    start = os.environ.get("START_DATE", "")
    end = os.environ.get("END_DATE", "")
    date_env = os.environ.get("DATE") or None
    publish = os.environ.get("PUBLISH", "1") == "1"
    keep_existing = os.environ.get("KEEP_EXISTING", "1") == "1"
    out_dir = Path(p.OUT_DIR)
    p.log(f"vision1s symbols={symbols} start={start or '(update)'} end={end or '(yesterday)'} "
          f"date={date_env or '(yesterday)'} publish={publish} keep_existing={keep_existing} "
          f"out={out_dir} dataset={p.DATASET}")

    seeded = None
    if keep_existing:
        seeded = _seed_existing(out_dir, p.DATASET)

    rc = 0
    updated = 0
    skipped = 0
    for sym in symbols:
        if start:
            args = SimpleNamespace(symbol=sym, start=start, end=end or None,
                                   publish=False, dataset=p.DATASET)
            rc |= p.cmd_backfill(args)
            updated += 1
        else:
            args = SimpleNamespace(symbol=sym, date=date_env, publish=False, out=str(out_dir))
            try:
                rc |= p.cmd_update(args)
                updated += 1
            except p.Unavailable as e:
                p.log(f"[update] {sym} 跳过（源站未发布/行数不足）: {e}")
                skipped += 1
            except (Exception, SystemExit) as e:
                p.log(f"[update] {sym} FAILED: {str(e)[:300]}")
                rc = 1

    p.cmd_audit(SimpleNamespace())
    if rc:
        p.log("存在失败区间，跳过发布；重跑同一命令可续传")
        return rc
    if not updated:
        p.log("没有可发布的新数据，跳过发布")
        return 0
    if publish:
        if keep_existing and not seeded:
            p.log("ERROR 线上现有年度文件未全部拉回 staging，拒绝发布（否则新版本会覆盖丢失其它年份）；"
                  "确认要全量重建请设 KEEP_EXISTING=0")
            return 1
        p.publish_dataset(out_dir, p.DATASET,
                          f"vision-1s-spot {start or date_env or 'update'}..{end or 'latest'}")
    return 0
