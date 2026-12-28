"""PF 链上成交回填编排器（本地运行，自动分批推送 Kaggle kernel 直到补齐）。

- 目标区间：2026-10-01 ~ 2026-12-12（可用 START/END 覆盖）
- 进度唯一判据：GitHub Release 里是否已出现该日的 `pf_chain_<day>.parquet` 资产
  （Kaggle script kernel 在运行期 `kernels logs` 返回空，不可作为进度源）
- 每批最多 BATCH 天；批次内逐日 PUBLISH=1，kernel 中途死掉也不丢已发布的天
- 运行期每 POLL 秒打印一次增量发布，并写心跳文件 HEARTBEAT
- 某轮零新增 -> 降速/缩批；连续 NO_PROGRESS_LIMIT 轮零新增才退出
"""
import json
import os
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone

HIS_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BT_ROOT = os.path.join(os.path.dirname(HIS_ROOT), 'bn_bt')
ROOT = BT_ROOT
SLUG = 'byh850515/pf-chain-daily-v1'
GH_REPO = 'bailiang0369/pf-chain-data'
START = os.environ.get('START', '2026-10-01')
END = os.environ.get('END', '2026-12-12')
BATCH = int(os.environ.get('BATCH', '6'))
CHUNK = os.environ.get('CHUNK', '2000')
RPS = float(os.environ.get('RPS', '12'))
POLL = int(os.environ.get('POLL', '180'))
RUN_LIMIT_H = float(os.environ.get('RUN_LIMIT_H', '13.0'))
NO_PROGRESS_LIMIT = int(os.environ.get('NO_PROGRESS_LIMIT', '4'))
TMP = os.path.join(HIS_ROOT, '.codebuddy', 'tmp')
STATS = os.path.join(TMP, 'pf_backfill_stats.jsonl')
HEARTBEAT = os.path.join(TMP, 'pf_backfill_heartbeat.json')
TOKEN = json.load(open(os.path.expanduser('~/.codebuddy/settings.json'),
                       encoding='utf-8'))['env']['GH_TOKEN']


def log(msg):
    line = '%s %s' % (datetime.now(timezone.utc).strftime('%m-%d %H:%M:%SZ'), msg)
    print(line, flush=True)


def hb(**kw):
    os.makedirs(TMP, exist_ok=True)
    kw['at'] = datetime.now(timezone.utc).isoformat()
    tmp = HEARTBEAT + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(kw, f, ensure_ascii=False)
    os.replace(tmp, HEARTBEAT)


def gh(path):
    req = urllib.request.Request('https://api.github.com' + path,
                                 headers={'Authorization': 'Bearer ' + TOKEN,
                                          'User-Agent': 'pf-backfill'})
    return json.loads(urllib.request.urlopen(req, timeout=30).read())


def published():
    """已发布日期：月度 meta 的 days[day].complete + 历史 data-YYYY-MM-DD tag。"""
    sys.path.insert(0, HIS_ROOT)
    from pfdata import release_index as ri
    out = set()
    for pg in (1, 2, 3):
        try:
            d = gh('/repos/%s/releases?per_page=100&page=%d' % (GH_REPO, pg))
        except Exception as e:
            log('gh err %s' % str(e)[:80])
            continue
        if not d:
            break
        for r in d:
            tag = r.get('tag_name', '')
            assets = {a.get('name'): a.get('browser_download_url') for a in r.get('assets', [])}
            if tag.startswith('data-') and any(n.startswith('pf_chain_') for n in assets):
                out.add(tag[5:])
            elif tag == ri.MONTHLY_TAG:
                for name, url in assets.items():
                    if not name.startswith('meta_') or not name.endswith('.json'):
                        continue
                    try:
                        req = urllib.request.Request(url, headers={'User-Agent': 'pf-backfill'})
                        raw = urllib.request.urlopen(req, timeout=30).read()
                        out |= ri.load_monthly_done_days(raw)
                    except Exception as e:
                        log('monthly meta err %s: %s' % (name, str(e)[:80]))
    return out


def kernel_status():
    try:
        r = subprocess.run(['kaggle', 'kernels', 'status', SLUG],
                           capture_output=True, text=True, encoding='utf-8',
                           errors='replace', timeout=120)
    except Exception as e:
        return 'STATUS_ERR ' + str(e)[:60]
    lines = ((r.stdout or '') + (r.stderr or '')).strip().splitlines()
    return lines[-1] if lines else ''


def is_active(st):
    low = st.lower()
    return 'running' in low or 'queued' in low


def fetch_logs():
    try:
        r = subprocess.run(['kaggle', 'kernels', 'logs', SLUG],
                           capture_output=True, encoding='utf-8', errors='replace',
                           timeout=180)
    except Exception:
        return ''
    raw = (r.stdout or '').strip()
    if not raw:
        return ''
    for cand in (raw, raw.lstrip(',')):
        try:
            arr = json.loads(cand)
            if isinstance(arr, list):
                return ''.join(x.get('data', '') for x in arr)
        except Exception:
            pass
    return raw


def parse_stats(txt, batch, round_i=0):
    os.makedirs(TMP, exist_ok=True)
    if txt:
        ldir = os.path.join(TMP, 'pf_logs')
        os.makedirs(ldir, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime('%m%d_%H%M%S')
        with open(os.path.join(ldir, 'r%d_%s.log' % (round_i, stamp)), 'w',
                  encoding='utf-8') as f:
            f.write('\n'.join(batch) + '\n----\n' + txt)
    n = 0
    with open(STATS, 'a', encoding='utf-8') as f:
        for ln in txt.splitlines():
            s = ln.strip()
            if not s.startswith('[') or 'day ' not in s:
                continue
            if 'DONE rows=' in s or 'INCOMPLETE' in s or 'abort-day' in s:
                f.write(json.dumps({'at': datetime.now(timezone.utc).isoformat(),
                                    'batch': batch, 'line': s}, ensure_ascii=False) + '\n')
                n += 1
    return n


def push(batch, rps):
    args = [sys.executable, os.path.join(BT_ROOT, 'kaggle_launcher.py'), '--project', 'pfchain',
            '--no-wait', '--no-logs',
            '--set', 'DATES=' + ','.join(batch),
            '--set', 'PF_CHUNK=' + CHUNK,
            '--set', 'PF_RPS=%s' % rps,
            '--set', 'PUBLISH=1',
            '--set', 'SKIP_PUBLISHED=1']
    try:
        r = subprocess.run(args, cwd=BT_ROOT, capture_output=True, text=True,
                           encoding='utf-8', errors='replace', timeout=1200)
    except Exception as e:
        return 1, 'push exception ' + str(e)[:120]
    out = ((r.stdout or '') + (r.stderr or '')).strip().splitlines()
    return r.returncode, (out[-1] if out else '')


def wait_until_idle(seen, round_i, batch):
    """等到 kernel 不再 RUNNING/QUEUED；期间持续观察新发布的天。"""
    t0 = time.time()
    last_gain = time.time()
    while True:
        time.sleep(POLL)
        st = kernel_status()
        cur = published()
        new = sorted(cur - seen)
        if new:
            log('  + 新发布 %s（累计 %d）' % (','.join(new), len(cur)))
            seen |= set(new)
            last_gain = time.time()
            hb(phase='running', round=round_i, batch=batch, status=st,
               new=new, published=len(cur))
        else:
            hb(phase='running', round=round_i, batch=batch, status=st,
               published=len(cur))
        if not is_active(st):
            log('kernel 结束: %s' % st)
            return st, cur
        el = (time.time() - t0) / 3600.0
        if el > RUN_LIMIT_H:
            log('WARN 单轮已 %.1fh 仍 RUNNING，停止等待进入下一轮' % el)
            return st, cur
        if (time.time() - last_gain) / 3600.0 > 2.5:
            log('WARN 已 2.5h 无新增发布（kernel 仍在跑），继续等待')


def main():
    d0 = datetime.strptime(START, '%Y-%m-%d')
    d1 = datetime.strptime(END, '%Y-%m-%d')
    days = []
    while d0 <= d1:
        days.append(d0.strftime('%Y-%m-%d'))
        d0 += timedelta(days=1)
    log('target %s..%s = %d days, batch=%d chunk=%s rps=%s'
        % (START, END, len(days), BATCH, CHUNK, RPS))

    st = kernel_status()
    log('当前 kernel 状态: %s' % st)
    rps = RPS
    batch_n = BATCH
    no_progress = 0
    fails = {}

    for round_i in range(1, 200):
        seen = published()
        # 失败过的日子排到队尾，避免一天反复卡住阻塞其它天的推进
        rem = sorted([d for d in days if d not in seen],
                     key=lambda d: (fails.get(d, 0), d))
        log('第 %d 轮：已发布 %d/%d，剩 %d 天'
            % (round_i, len(days) - len(rem), len(days), len(rem)))
        hb(phase='round_start', round=round_i, published=len(seen), remain=len(rem))
        if not rem:
            log('ALL_DONE %d 天全部发布' % len(days))
            hb(phase='all_done', published=len(seen), remain=0)
            return 0

        st = kernel_status()
        if is_active(st):
            log('kernel 仍在运行（%s），先等它结束' % st)
            hb(phase='waiting_prev', round=round_i, status=st)
            st, seen = wait_until_idle(seen, round_i, [])
            txt0 = fetch_logs()
            if txt0:
                n0 = parse_stats(txt0, ['<prev-version>'], round_i)
                log('上一版日志 %d 字符，落盘统计 %d 行' % (len(txt0), n0))
                for ln in txt0.splitlines():
                    if '[chunk' in ln and '放弃' in ln:
                        log('  ' + ln.strip()[:160])
            rem = [d for d in days if d not in seen]
            if not rem:
                log('ALL_DONE %d 天全部发布' % len(days))
                hb(phase='all_done', published=len(seen), remain=0)
                return 0

        batch = rem[:batch_n]
        log('推送批次 %s (rps=%s chunk=%s)' % (batch, rps, CHUNK))
        hb(phase='pushing', round=round_i, batch=batch, rps=rps)
        rc, msg = push(batch, rps)
        log('push rc=%s %s' % (rc, msg))
        if rc != 0:
            no_progress += 1
            time.sleep(120)
            if no_progress >= NO_PROGRESS_LIMIT:
                log('ERROR 连续 %d 轮推送失败，退出' % no_progress)
                return 1
            continue

        before = set(batch) & published()
        st, cur = wait_until_idle(set(seen), round_i, batch)
        gained = len((cur & set(batch)) - before)
        log('本轮新增发布 %d 天，区间累计 %d/%d' % (gained, len(cur & set(days)), len(days)))
        for d in batch:
            if d not in cur:
                fails[d] = fails.get(d, 0) + 1
                log('  未发布 %s（累计失败 %d 轮）' % (d, fails[d]))

        txt = fetch_logs()
        if txt:
            n = parse_stats(txt, batch, round_i)
            log('日志 %d 字符，落盘统计 %d 行' % (len(txt), n))
            bad = [ln.strip() for ln in txt.splitlines()
                   if 'INCOMPLETE' in ln or 'abort-day' in ln]
            for b in bad[:6]:
                log('  异常: ' + b[:200])
        else:
            log('日志为空（运行期或已丢失），仅以 Release 为准')

        if gained == 0:
            no_progress += 1
            rps = max(6.0, rps * 0.7)
            batch_n = max(2, batch_n // 2)
            log('无进展 -> 降速 rps=%.1f batch=%d (%d/%d)'
                % (rps, batch_n, no_progress, NO_PROGRESS_LIMIT))
            if no_progress >= NO_PROGRESS_LIMIT:
                log('ERROR 连续 %d 轮无进展，退出' % no_progress)
                hb(phase='error_no_progress', round=round_i, published=len(cur))
                return 1
        else:
            no_progress = 0
            if rps < RPS:
                rps = min(RPS, rps * 1.3)
            if batch_n < BATCH:
                batch_n = min(BATCH, batch_n + 1)
            log('有进展 -> rps=%.1f batch=%d' % (rps, batch_n))
    log('ERROR 轮次上限')
    return 1


if __name__ == '__main__':
    sys.exit(main())
