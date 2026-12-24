"""Kaggle 入口：币安现货 1s K 线 L1 标准化 + 发布公开 Kaggle Dataset。

由 bn_bt/kaggle_launcher.py 的 PROJECTS["vision1s"] 调用（entry 指向本模块 main）。
放在仓库顶层而非 binance_vision/ 下，避免与 Kaggle 环境预装的
`binance_vision` PyPI 包发生命名空间冲突。

环境变量：
  SYMBOLS      逗号分隔，默认 BTCUSDT,ETHUSDT
  START_DATE   backfill 起始日；为空则只做 update（默认 UTC 昨天）
  END_DATE     backfill 结束日（默认 UTC 昨天）
  DATE         update 指定日（可选）
  PUBLISH      1 = 发布/更新 Dataset（默认 1）
  OUT_DIR      本地 staging 目录（Kaggle 默认 /kaggle/working/vision_1s）
"""
from __future__ import annotations

import os
import sys
from types import SimpleNamespace

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "binance_vision"))
import pipeline_1s as p  # noqa: E402


def main() -> int:
    symbols = [s.strip() for s in os.environ.get("SYMBOLS", "BTCUSDT,ETHUSDT").split(",")
               if s.strip()]
    start = os.environ.get("START_DATE", "")
    end = os.environ.get("END_DATE", "")
    publish = os.environ.get("PUBLISH", "1") == "1"
    p.log(f"vision1s symbols={symbols} start={start or '(update)'} end={end} "
          f"publish={publish} out={p.OUT_DIR} dataset={p.DATASET}")

    rc = 0
    for sym in symbols:
        if start:
            args = SimpleNamespace(symbol=sym, start=start, end=end or None,
                                   publish=False, dataset=p.DATASET)
            rc |= p.cmd_backfill(args)
        else:
            args = SimpleNamespace(symbol=sym, date=os.environ.get("DATE") or None,
                                   publish=False, out=str(p.OUT_DIR))
            rc |= p.cmd_update(args)

    p.cmd_audit(SimpleNamespace())
    if rc:
        p.log("存在失败区间，跳过发布；重跑同一命令可续传")
        return rc
    if publish:
        p.publish_dataset(p.OUT_DIR, p.DATASET,
                          f"vision-1s-spot {start or 'update'}..{end or 'latest'}")
    return 0
