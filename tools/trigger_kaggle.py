#!/usr/bin/env python3
"""GitHub Actions 用的轻量 Kaggle 触发/等待器。

GHA 只负责定时与状态检查，重计算全部在 Kaggle 发生。支持两种入口：
  --entry <module>      用 bootstrap 克隆 bn_hisdata 后 importlib.import_module(entry).main()
  --code-file <path>    把 env 头注入现有独立脚本（如 orderbook/kaggle/run_orderbook.py）
                        再作为 code_file 上传

凭据从 GHA secrets 注入的 env 读取，写到内核私有代码头；日志脱敏，不打印值。
用法示例：
  python tools/trigger_kaggle.py --slug byh850515/pf-chain-daily-v1 \
      --entry pfdata.daily --secrets PF_API_KEY,PF_RPC_URLS,GH_TOKEN \
      --set PUBLISH=1 --set MONTHLY=1 --set SKIP_PUBLISHED=1 --wait --wait-min 60
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

BOOTSTRAP = '''import importlib, os, subprocess, sys, time
_T0 = time.time()
REPO = "https://github.com/bailiang0369/bn_hisdata.git"
D = "/tmp/bn_hisdata"
if not os.path.isdir(D + "/.git"):
    subprocess.run(["git", "clone", "--depth=1", REPO, D], check=True)
else:
    subprocess.run(["git", "-C", D, "pull", "--depth=1"], check=True)
sys.path.insert(0, D)
req = os.path.join(D, "requirements.txt")
if os.path.exists(req):
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "-r", req], check=True)
print("[boot] entry=%s elapsed=%.1fs" % (os.environ.get("KAGGLE_ENTRY"), time.time() - _T0), flush=True)
importlib.import_module(os.environ["KAGGLE_ENTRY"]).main()
'''


def mask(text: str, secrets: list[str]) -> str:
    for s in secrets:
        if s:
            text = text.replace(s, '***')
    return text


def kg(args: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(['kaggle', *args], capture_output=True, text=True,
                          encoding='utf-8', errors='replace')


def status_line(slug: str) -> str:
    r = kg(['kernels', 'status', slug])
    return mask(((r.stdout or '') + (r.stderr or '')).strip(), [])


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--slug', required=True)
    ap.add_argument('--title', default='', help='kernel title (should resolve to slug)')
    ap.add_argument('--entry', help='module entry in bn_hisdata')
    ap.add_argument('--code-file', help='standalone script to prepend env header to')
    ap.add_argument('--set', action='append', default=[], metavar='K=V')
    ap.add_argument('--secrets', default='', help='comma-separated env names to copy from GHA secrets')
    ap.add_argument('--wait', action='store_true')
    ap.add_argument('--wait-min', type=int, default=360)
    ap.add_argument('--interval', type=int, default=60)
    ap.add_argument('--force', action='store_true', help='push even if slug is RUNNING/QUEUED')
    ap.add_argument('--no-push', action='store_true')
    a = ap.parse_args()
    assert a.entry or a.code_file, 'need --entry or --code-file'

    env: dict[str, str] = {}
    secrets: list[str] = []
    for kv in a.set:
        if '=' in kv:
            k, v = kv.split('=', 1)
            env[k.strip()] = v.strip()
    for name in [x.strip() for x in a.secrets.split(',') if x.strip()]:
        v = os.environ.get(name, '')
        if not v:
            print(f'[warn] missing secret {name}', flush=True)
        else:
            env[name] = v
            secrets.append(v)
    # 私有内核 clone 需要 token；公开仓库匿名亦可
    if 'GH_TOKEN' not in env and os.environ.get('GH_TOKEN'):
        env['GH_TOKEN'] = os.environ['GH_TOKEN']
        secrets.append(env['GH_TOKEN'])

    ku, kk = os.environ.get('KAGGLE_USERNAME', ''), os.environ.get('KAGGLE_KEY', '')
    if ku and kk:
        secrets.extend([ku, kk])

    st = status_line(a.slug)
    print(f'[status] {a.slug}: {st}', flush=True)
    if not a.force and ('RUNNING' in st or 'QUEUED' in st):
        print(f'[skip] {a.slug} busy', flush=True)
        return 0
    if 'Permission' in st or 'wrong kernel slug' in st:
        print(f'[error] {a.slug} inaccessible', flush=True)
        return 1

    if ku and kk and not a.no_push:
        kdir = Path.home() / '.kaggle'
        kdir.mkdir(parents=True, exist_ok=True)
        (kdir / 'kaggle.json').write_text(json.dumps({'username': ku, 'key': kk}), encoding='utf-8')
        os.chmod(kdir / 'kaggle.json', 0o600)

    env['KAGGLE_ENTRY'] = a.entry or ''
    header = 'import os as _os\n' + ''.join(
        f'_os.environ[{k!r}] = {v!r}\n' for k, v in env.items())
    if a.entry:
        code = header + BOOTSTRAP
        fname = 'kaggle_bootstrap.py'
    else:
        code = header + Path(a.code_file).read_text(encoding='utf-8')
        fname = Path(a.code_file).name

    d = tempfile.mkdtemp(prefix='gha_kaggle_')
    (Path(d) / fname).write_text(code, encoding='utf-8')
    meta = {
        'id': a.slug,
        'title': a.title or a.slug.rsplit('/', 1)[-1].replace('-', ' ').title(),
        'code_file': fname, 'language': 'python', 'kernel_type': 'script',
        'is_private': True, 'enable_gpu': False, 'enable_internet': True,
        'dataset_sources': [],
    }
    (Path(d) / 'kernel-metadata.json').write_text(
        json.dumps(meta, ensure_ascii=False, indent=2), encoding='utf-8')

    if not a.no_push:
        r = kg(['kernels', 'push', '-p', d])
        out = mask(((r.stdout or '') + (r.stderr or '')).strip(), secrets)
        print(f'[push] {a.slug} rc={r.returncode}: {out[-600:]}', flush=True)
        if r.returncode != 0:
            return 1

    if not a.wait:
        return 0

    t0 = time.time()
    while time.time() - t0 < a.wait_min * 60:
        st = status_line(a.slug)
        if 'COMPLETE' in st:
            print(f'[done] {a.slug} {int(time.time() - t0)}s', flush=True)
            return 0
        if 'ERROR' in st or 'CANCEL' in st:
            r = kg(['kernels', 'logs', a.slug])
            tail = mask(((r.stdout or '') + (r.stderr or '')).strip()[-2000:], secrets)
            print(f'[error] {a.slug}: {st}\n{tail}', flush=True)
            return 1
        print(f'[poll] {a.slug} {int(time.time() - t0)}s {st}', flush=True)
        time.sleep(a.interval)
    print(f'[timeout] {a.slug} after {a.wait_min}min', flush=True)
    return 2


if __name__ == '__main__':
    raise SystemExit(main())
