"""Predict.fun BTC Up/Down 链上成交按日重建（Kaggle 入口，默认 5m，支持 PF_WINDOW_MIN=15）。

背景：PF 的 OrderFilled 全部在 BNB Chain 上可查，不需要录制、不需要付费归档。
本模块按 UTC 日期拉取交易所合约的 OrderFilled 日志，按窗口 token 映射只保留本市场
（默认 btc-updown-5m-*；PF_WINDOW_MIN=15 对应 btc-updown-15m-*）的成交，
写每日 parquet，可选发布到 GitHub Release。

端点选择（2026-12-13 实测）：
  - NodeReal 公开端点：支持 5000 块跨度、可回溯 60 天，但过密请求会「静默返回空数组」，
    本模块用限速 + 空结果重试 + 分块落盘来对抗；
  - publicnode：只服务最近约 18 小时，超过后静默返回空，跨度上限约 1000 块（2 万条），
    只作为近期兜底；
  - 1rpc / drpc / dataseed / defibit / blockpi 等对 getLogs 有 50~100 块硬限制或直接拒绝，不可用。

环境变量：
  DATES      逗号分隔的 UTC 日期，如 "2026-12-12" 或 "2026-12-10,2026-12-11"
  START_DATE/END_DATE  不想列日期时用区间（含端点）
  OUT_DIR    输出目录（默认 /kaggle/working/pf_chain）
  PUBLISH    1 = 发布到 GitHub Release（默认 0）
  GH_REPO    发布目标仓库（默认 bailiang0369/pf-chain-data）
  MONTHLY    1 = 月度文件发布（默认 1）；0 = 旧每日 tag 发布（仅兼容）
  PF_TAG     月度发布固定 tag（默认 pf-chain-v1；15m 默认 pf-chain-15m-v1）
  PF_WINDOW_MIN  窗口分钟数（默认 5；15 = btc-updown-15m-*，共用同一合约，需独立 OUT_DIR/PF_TAG）
  PF_API_KEY PF API key（取窗口 -> token 映射与结算结果）
  PF_CHUNK   单次 eth_getLogs 区块跨度（默认 2000；NodeReal 上限约 5000）
  PF_RPS     全局请求速率上限（默认 10 次/分钟）
  PF_CHUNK_WORKERS  单日分块并发拉取线程数（默认 4；配合 PF_RPS 提速）
  PF_MAX_CHUNKS 0=全部；>0 只拉前 N 块（冒烟用，partial 不发布）

输出：OUT_DIR/pf_chain_YYYY-MM-DD.parquet 与 meta_YYYY-MM-DD.json（逐日）
发布：固定 tag pf-chain-v1 下 pf_chain_{YYYY-MM}.parquet + meta_{YYYY-MM}.json
      （当月文件每日覆盖上传，跨月冻结；历史 data-YYYY-MM-DD tag 只读保留）
断点：OUT_DIR/.tmp/YYYY-MM-DD/c_<a>_<b>.parquet 分块落盘，重跑自动跳过已完成块
"""
import gzip
import json
import os
import statistics
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime, timedelta, timezone

API = 'https://api.predict.fun'
TOPIC = '0xd0a08e8c493f9c94f29311604c9de1b4e8c8d4c06bd0c789af57f2d65bfec0f6'  # OrderFilled(...)
WIN_MIN = int(os.environ.get('PF_WINDOW_MIN', '5'))
assert WIN_MIN in (5, 15), 'PF_WINDOW_MIN 仅支持 5 或 15'
W = WIN_MIN * 60
CATEGORY = 'btc-updown-%dm' % WIN_MIN
DAY = 86400
GH_API = 'https://api.github.com'

# 每个端点：(url, getLogs 最大块跨度, 最多可回溯小时数或 None=不限)
# 2026-12-25 观测：NodeReal 公共 key 月度额度耗尽（429 "reached your monthly quota limit"，
# 本地/serv00/Kaggle 一致）；publicnode 查历史 getLogs 需个人 token（403 archive），且在
# Kaggle 上连续请求约 18 次会被取消（CANCEL_ACKNOWLEDGED）；dataseed/defibit 对 eth_getLogs
# 任意跨度都 limit exceeded。publicnode 已从默认列表移除（历史不可用且会触发取消）。
# 要接自备端点/个人 token：PF_RPC_URLS="url1|5000|60,url2|1000|17"（| 后可省）。
def _parse_endpoints(raw):
    out = []
    for item in raw.split(','):
        item = item.strip()
        if not item:
            continue
        parts = [x.strip() for x in item.split('|')]
        url = parts[0]
        max_span = int(parts[1]) if len(parts) > 1 and parts[1] else 5000
        backtrack_h = float(parts[2]) if len(parts) > 2 and parts[2] else None
        out.append((url, max_span, backtrack_h))
    return out


ENDPOINTS = (_parse_endpoints(os.environ['PF_RPC_URLS'])
             if os.environ.get('PF_RPC_URLS') else [
    ('https://bsc-mainnet.nodereal.io/v1/64a9df0874fb4a93b9d0a3849de012d3', 5000, None),
])
EXCHANGES = [x.strip() for x in os.environ.get(
    'PF_EXCHANGES', '0x8BC070BEdAB741406F4B1Eb65A72bee27894B689').split(',') if x.strip()]

CHUNK = int(os.environ.get('PF_CHUNK', '2000'))
RPS = float(os.environ.get('PF_RPS', '10'))          # 每分钟请求数上限
CHUNK_WORKERS = int(os.environ.get('PF_CHUNK_WORKERS', '4'))  # 单日分块并发线程数
MAX_CHUNKS = int(os.environ.get('PF_MAX_CHUNKS', '0'))
OUT_DIR = os.environ.get('OUT_DIR',
                         '/kaggle/working/pf_chain' if WIN_MIN == 5
                         else '/kaggle/working/pf_chain_15m')
PUBLISH = os.environ.get('PUBLISH', '0') == '1'
SKIP_PUBLISHED = os.environ.get('SKIP_PUBLISHED', '0') == '1'
GH_REPO = os.environ.get('GH_REPO', 'bailiang0369/pf-chain-data')
MONTHLY = os.environ.get('MONTHLY', '1') == '1'
# BATCH_PUBLISH=1：逐日只写本地 parquet/meta，全部算完后一次性合并上传月度文件，
# 避免多日补数时每天下载/重压/上传 700MB 月度 parquet（可省 80%+ 墙钟时间）。
BATCH_PUBLISH = os.environ.get('BATCH_PUBLISH', '0') == '1'
PF_TAG = os.environ.get('PF_TAG', 'pf-chain-v1' if WIN_MIN == 5 else 'pf-chain-15m-v1')
UA = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
      '(KHTML, like Gecko) Chrome/120.0 Safari/537.36')

HEADER_RPS = float(os.environ.get('PF_HEADER_RPS', '90'))

_rate_lock = threading.Lock()
_last_req = [0.0, 0.0]


def _pace(heavy=True):
    """全局匀速：getLogs 用 PF_RPS，区块头查询用 PF_HEADER_RPS（两者分开口径）。"""
    with _rate_lock:
        i = 0 if heavy else 1
        rate = RPS if heavy else HEADER_RPS
        gap = 60.0 / max(0.1, rate)
        wait = _last_req[i] + gap - time.time()
        if wait > 0:
            time.sleep(wait)
        _last_req[i] = time.time()


# ---------------------------------------------------------------- 通用 HTTP
def _http(url, data=None, headers=None, timeout=120, tries=4, pace=False, heavy=True,
          method=None):
    last = None
    for i in range(tries):
        try:
            if pace:
                _pace(heavy)
            req = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
                enc = r.headers.get('Content-Encoding')
            if enc == 'gzip' or raw[:2] == b'\x1f\x8b':
                raw = gzip.decompress(raw)
            return raw
        except urllib.error.HTTPError as e:
            body = ''
            try:
                body = e.read()[:200].decode('utf-8', 'replace')
            except Exception:
                pass
            last = '%s %s' % (e, body)
            if i == tries - 1:
                break
            time.sleep(1.0 * (i + 1))
        except Exception as e:
            last = e
            if i == tries - 1:
                break
            time.sleep(1.0 * (i + 1))
    raise RuntimeError('http fail %s: %s' % (url.split('?')[0], str(last)[:200]))


def api(path, tries=3):
    key = os.environ.get('PF_API_KEY', '')
    if not key:
        raise RuntimeError('PF_API_KEY 未设置')
    raw = _http(API + path, headers={'x-api-key': key, 'User-Agent': UA},
                timeout=25, tries=tries)
    return json.loads(raw)


# ---------------------------------------------------------------- RPC
def _rpc_one(url, method, params, timeout=180, heavy=True):
    body = json.dumps({'jsonrpc': '2.0', 'id': 1, 'method': method, 'params': params}).encode()
    raw = _http(url, data=body, headers={'Content-Type': 'application/json',
                                         'Accept-Encoding': 'gzip', 'User-Agent': UA},
                timeout=timeout, tries=1, pace=True, heavy=heavy)
    d = json.loads(raw)
    if 'error' in d:
        raise RuntimeError(str(d['error'])[:100])
    return d['result']


class RPCQuota(RuntimeError):
    """所有可用端点都因额度/限流（429/quota/rate limit）不可用，重试无意义。"""


def rpc(method, params, timeout=180, age_h=None):
    """按端点顺序尝试；getLogs 空数组视为可疑（NodeReal 限流时静默返回空）。

    ``age_h`` 为查询区块距今小时数，用于跳过回溯深度不够的端点（如只服务最近 17h 的公共节点）。
    """
    heavy = method == 'eth_getLogs'
    need = 0
    if heavy and params:
        q = params[0]
        need = int(q.get('toBlock', 0), 16) - int(q.get('fromBlock', 0), 16) + 1
    err = None
    tried = 0
    quota = True
    for url, max_span, backtrack_h in ENDPOINTS:
        host = url.split('/')[2]
        if need and max_span < need:
            err = 'span %d > %s(%d)' % (need, host, max_span)
            continue
        if age_h is not None and backtrack_h is not None and age_h > backtrack_h:
            err = 'age %.1fh > %s(%.1fh)' % (age_h, host, backtrack_h)
            continue
        tried += 1
        try:
            r = _rpc_one(url, method, params, timeout, heavy=heavy)
            if heavy and not r:
                err = 'empty from %s' % host
                quota = False
                continue
            return r
        except Exception as e:
            msg = str(e)
            err = msg[:120]
            low = msg.lower()
            if not any(k in low for k in ('429', 'quota', 'rate limit', 'too many')):
                quota = False
    if tried and quota:
        raise RPCQuota('rpc %s 额度/限流不可用: %s' % (method, err))
    raise RuntimeError('rpc %s failed: %s' % (method, err))


# ---------------------------------------------------------------- 市场元数据
def fetch_meta(windows, tries=3):
    def one(ts):
        for i in range(tries):
            try:
                d = api('/v1/categories/%s-%d' % (CATEGORY, ts))['data']
                m = (d.get('markets') or [None])[0]
                if not m:
                    return ts, {}, {}
                toks = {int(o['onChainId']): o['name'] for o in (m.get('outcomes') or [])}
                st = {o['name']: o.get('status') for o in (m.get('outcomes') or [])}
                meta = {'slug': d.get('slug'), 'question': m.get('question'),
                        'status': m.get('status'), 'resolution': m.get('resolution'),
                        'resolvedAt': m.get('resolvedAt'),
                        'feeRateBps': m.get('feeRateBps'),
                        'outcomeStatus': st}
                return ts, toks, meta
            except Exception:
                time.sleep(0.6 * (i + 1))
        return ts, {}, {}

    tokmap, meta = {}, {}

    def merge(results):
        for ts, toks, m in results:
            if toks:
                meta[ts] = m
                for t, name in toks.items():
                    tokmap[t] = (ts, name)

    with ThreadPoolExecutor(max_workers=6) as ex:
        merge(ex.map(one, windows))

    # 缺窗口单独补：并发降到 2、退避拉长（PF 元数据接口偶发 429/5xx）
    for attempt in range(4):
        missing = [w for w in windows if w not in meta]
        if not missing:
            break
        print('  [meta] 缺 %d 个窗口，补第 %d 轮: %s%s'
              % (len(missing), attempt + 1, missing[:6], '...' if len(missing) > 6 else ''),
              flush=True)
        time.sleep(1.5 * (attempt + 1))
        with ThreadPoolExecutor(max_workers=2) as ex:
            merge(ex.map(one, missing))

    missing = [w for w in windows if w not in meta]
    return tokmap, meta, missing


# ---------------------------------------------------------------- 区块 <-> 时间
_bt_cache = {}


def block_time(n):
    if n not in _bt_cache:
        b = rpc('eth_getBlockByNumber', [hex(n), False])
        _bt_cache[n] = int(b['timestamp'], 16)
    return _bt_cache[n]


def head_block():
    return int(rpc('eth_blockNumber', []), 16)


def block_at(ts, lo=0, hi=None):
    if hi is None:
        hi = head_block()
    while lo < hi:
        mid = (lo + hi) // 2
        if block_time(mid) < ts:
            lo = mid + 1
        else:
            hi = mid
    return lo


def build_ts_of(anchors):
    """anchors: 递增的 [(block, ts)]；块区间内线性插值。"""
    from bisect import bisect_right
    blocks = [a[0] for a in anchors]

    def ts_of(bn):
        i = bisect_right(blocks, bn) - 1
        if i < 0:
            i = 0
        if i >= len(anchors) - 1:
            i = len(anchors) - 2
        a0, t0 = anchors[i]
        a1, t1 = anchors[i + 1]
        return int(round(t0 + (bn - a0) * (t1 - t0) / max(1, a1 - a0)))

    return ts_of


# ---------------------------------------------------------------- 解析
def parse_logs(logs, tokmap, ts_of):
    out = []
    for l in logs:
        data = l.get('data') or ''
        if len(data) < 2 + 64 * 5:
            continue
        try:
            w = [int(data[2:][i:i + 64], 16) for i in range(0, 320, 64)]
        except ValueError:
            continue
        maker_asset, taker_asset, mamt, tamt, fee = w
        bn = int(l['blockNumber'], 16)
        ts = ts_of(bn)
        tp = l.get('topics') or []
        maker = '0x' + tp[2][-40:] if len(tp) > 2 else ''
        taker = '0x' + tp[3][-40:] if len(tp) > 3 else ''
        if maker_asset == 0 and taker_asset in tokmap:
            win, name = tokmap[taker_asset]
            if tamt <= 0:
                continue
            out.append((ts, bn, win, name, 'BUY', mamt / tamt,
                        tamt / 1e18, fee / 1e18, l['transactionHash'], maker, taker))
        elif taker_asset == 0 and maker_asset in tokmap:
            win, name = tokmap[maker_asset]
            if mamt <= 0:
                continue
            out.append((ts, bn, win, name, 'SELL', tamt / mamt,
                        mamt / 1e18, fee / 1e18, l['transactionHash'], maker, taker))
    return out


def write_rows(rows, path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    tbl = pa.table({
        'ts': pa.array([r[0] for r in rows], pa.int64()),
        'block': pa.array([r[1] for r in rows], pa.int32()),
        'window': pa.array([r[2] for r in rows], pa.int32()),
        'outcome': pa.array([r[3] for r in rows], pa.string()),
        'side': pa.array([r[4] for r in rows], pa.string()),
        'price': pa.array([r[5] for r in rows], pa.float32()),
        'size': pa.array([r[6] for r in rows], pa.float32()),
        'fee': pa.array([r[7] for r in rows], pa.float32()),
        'txhash': pa.array([r[8] for r in rows], pa.string()),
        'maker': pa.array([r[9] for r in rows], pa.string()),
        'taker': pa.array([r[10] for r in rows], pa.string()),
    })
    pq.write_table(tbl, path, compression='zstd', compression_level=5,
                   use_dictionary=['outcome', 'side', 'maker', 'taker'])
    return len(rows)


_GOOD_RANGE = [None]


def _probe_ok(age_h=None):
    """已成功过的区间探活：探针有数据 -> 当前的空区间按真实零成交处理。"""
    r = _GOOD_RANGE[0]
    if not r:
        return True
    try:
        logs = rpc('eth_getLogs', [{'address': EXCHANGES[0], 'topics': [TOPIC],
                                    'fromBlock': hex(r[0]), 'toBlock': hex(r[1])}],
                   age_h=age_h)
    except RPCQuota:
        raise
    except Exception:
        return False
    return bool(logs)


def fetch_chunk(a, b, tokmap, tmpdir, ts_of):
    """单块拉取；4 次为空先探活：探针正常=真零成交写空表，探针也空=限流放弃。"""
    path = os.path.join(tmpdir, 'c_%d_%d.parquet' % (a, b))
    if os.path.exists(path):
        try:
            import pyarrow.parquet as pq
            return pq.read_metadata(path).num_rows, 0, True
        except Exception:
            os.remove(path)
    age_h = (time.time() - ts_of(a)) / 3600.0
    last = None
    for attempt in range(4):
        try:
            logs = rpc('eth_getLogs', [{'address': EXCHANGES[0], 'topics': [TOPIC],
                                        'fromBlock': hex(a), 'toBlock': hex(b)}],
                       age_h=age_h)
        except RPCQuota:
            raise
        except Exception as e:
            last = str(e)[:90]
            time.sleep(min(60, 10 * (attempt + 1)))
            continue
        if not logs:
            last = 'empty'
            time.sleep(min(90, 20 * (attempt + 1)))
            continue
        if len(logs) >= 1000:
            _GOOD_RANGE[0] = (a, b)
        rows = parse_logs(logs, tokmap, ts_of)
        write_rows(rows, path)
        return len(rows), len(logs), False
    if _probe_ok(age_h):
        print('   [chunk %d-%d] 4次为空但探针正常 -> 按真实0条落盘' % (a, b), flush=True)
        write_rows([], path)
        return 0, 0, False
    print('   [chunk %d-%d] 放弃: %s' % (a, b, last), flush=True)
    return None, None, False


# ---------------------------------------------------------------- 单日
def do_day(day):
    d0 = int(datetime.strptime(day, '%Y-%m-%d').replace(tzinfo=timezone.utc).timestamp())
    windows = list(range(d0, d0 + DAY, W))
    tmpdir = os.path.join(OUT_DIR, '.tmp', day)
    os.makedirs(tmpdir, exist_ok=True)
    print('[day %s] windows=%d' % (day, len(windows)), flush=True)

    meta_path = os.path.join(OUT_DIR, 'meta_%s.json' % day)
    tokmap, meta, missing = {}, {}, []
    if os.path.exists(meta_path):
        try:
            cached = json.load(open(meta_path))
            for k, m in (cached.get('markets') or {}).items():
                meta[int(k)] = m
            for t, v in (cached.get('tokens') or {}).items():
                tokmap[int(t)] = (v[0], v[1])
        except Exception:
            meta, tokmap = {}, {}
    if not tokmap or len(meta) < len(windows):
        tokmap, meta, missing = fetch_meta(windows)
        json.dump({'day': day, 'windows': len(windows), 'meta_ok': len(meta),
                   'missing': missing,
                   'tokens': {str(t): [v[0], v[1]] for t, v in tokmap.items()},
                   'markets': {str(k): v for k, v in meta.items()}},
                  open(meta_path, 'w'))
    else:
        missing = [w for w in windows if w not in meta]
    print('[day %s] meta ok=%d/%d tokens=%d missing=%d'
          % (day, len(meta), len(windows), len(tokmap), len(missing)), flush=True)

    b0 = block_at(d0 - 900)
    b1 = block_at(d0 + DAY)
    chunks = [(a, min(a + CHUNK - 1, b1)) for a in range(b0, b1 + 1, CHUNK)]
    if MAX_CHUNKS:
        chunks = chunks[:MAX_CHUNKS]
    print('[day %s] blocks %d-%d chunks=%d chunk=%d rps=%.0f'
          % (day, b0, b1, len(chunks), CHUNK, RPS), flush=True)

    # 时间锚点：每 5 个 chunk 取一次块时间，块区间内线性插值（误差 <1s）
    every = max(1, int(os.environ.get('PF_ANCHOR_EVERY', '5')))
    anchor_blocks = sorted({a for i, (a, _) in enumerate(chunks) if i % every == 0} | {b1})
    anchors = [(n, block_time(n)) for n in anchor_blocks]
    ts_of = build_ts_of(anchors)
    print('[day %s] anchors=%d' % (day, len(anchors)), flush=True)

    t0 = time.time()
    unresolved, total_logs = [], 0
    zero_chunks = 0
    done = 0
    workers = max(1, min(CHUNK_WORKERS, len(chunks) or 1))

    def _on_chunk(a, b, res):
        nonlocal total_logs, zero_chunks, done
        nrows, nlogs, cached = res
        done += 1
        if nrows is None:
            unresolved.append((a, b))
            print('  [fail] chunk %d-%d 未取到数据' % (a, b), flush=True)
            # 连续取不到就别硬耗：限流时一天能白白烧掉一两个小时
            if len(unresolved) >= 3:
                print('  [abort-day] 已有 %d 个分块失败，放弃本日，继续下一天' % len(unresolved),
                      flush=True)
                return True
        else:
            total_logs += nlogs or 0
            if nrows == 0:
                zero_chunks += 1
            if done % 5 == 0 or done == len(chunks):
                print('  %d/%d chunks logs=%d %.0fs%s'
                      % (done, len(chunks), total_logs, time.time() - t0,
                         ' (cached)' if cached else ''), flush=True)
        return False

    if workers == 1:
        for a, b in chunks:
            if _on_chunk(a, b, fetch_chunk(a, b, tokmap, tmpdir, ts_of)):
                break
    else:
        print('[day %s] chunk workers=%d' % (day, workers), flush=True)
        chunk_iter = iter(chunks)
        stop = False
        with ThreadPoolExecutor(max_workers=workers) as ex:
            inflight = {}

            def _submit_next():
                try:
                    a, b = next(chunk_iter)
                except StopIteration:
                    return
                inflight[ex.submit(fetch_chunk, a, b, tokmap, tmpdir, ts_of)] = (a, b)

            for _ in range(workers):
                _submit_next()
            while inflight:
                done_set, _ = wait(list(inflight), return_when=FIRST_COMPLETED)
                for fut in done_set:
                    a, b = inflight.pop(fut)
                    if _on_chunk(a, b, fut.result()):
                        stop = True
                if not stop:
                    while len(inflight) < workers and not stop:
                        before = len(inflight)
                        _submit_next()
                        if len(inflight) == before:
                            break

    # 汇总
    import pyarrow.parquet as pq
    import pyarrow as pa
    want = {'c_%d_%d.parquet' % (a, b) for a, b in chunks}
    parts = sorted(f for f in os.listdir(tmpdir) if f in want)
    tbls = [pq.read_table(os.path.join(tmpdir, f)) for f in parts]
    if tbls:
        tbl = pa.concat_tables(tbls)
        win = tbl['window'].to_numpy()
        keep = (win >= d0) & (win < d0 + DAY)
        tbl = tbl.filter(pa.array(keep))
    else:
        tbl = None
    rows = tbl.num_rows if tbl is not None else 0
    wins = len(set(tbl['window'].to_pylist())) if tbl is not None else 0
    partial = len(chunks) < ((b1 - b0) // CHUNK + 1)
    print('[day %s] DONE rows=%d windows_hit=%d/%d unresolved=%d missing_meta=%d zero_chunks=%d%s'
          % (day, rows, wins, len(windows), len(unresolved), len(missing), zero_chunks,
             ' PARTIAL' if partial else ''), flush=True)

    if tbl is not None and rows:
        px = tbl['price'].to_numpy()
        sz = tbl['size'].to_numpy()
        fee = tbl['fee'].to_numpy()
        fshare = [float(fee[i]) / float(sz[i]) for i in range(0, rows, max(1, rows // 20000))
                  if sz[i] > 0]
        print('  price p1/p50/p99=%.4f/%.4f/%.4f size p50=%.2f fee_per_share_p50=%.4f'
              % (statistics.quantiles(px.tolist(), n=100)[0],
                 statistics.median(px.tolist()),
                 statistics.quantiles(px.tolist(), n=100)[98],
                 statistics.median(sz.tolist()),
                 statistics.median(fshare) if fshare else float('nan')),
              flush=True)

    pq_path = os.path.join(OUT_DIR, 'pf_chain_%s.parquet' % day)
    if tbl is not None and rows:
        pq.write_table(tbl, pq_path, compression='zstd', compression_level=5,
                       use_dictionary=['outcome', 'side', 'maker', 'taker'])
        print('  parquet %.1f MB -> %s' % (os.path.getsize(pq_path) / 1e6, pq_path), flush=True)

    # meta 补上产出统计，发布出去的元数据自带完整性凭证
    try:
        mj = json.load(open(meta_path))
        mj.update({'rows': rows, 'windows_hit': wins, 'logs': total_logs,
                   'unresolved': len(unresolved), 'partial': partial,
                   'zero_chunks': zero_chunks,
                   'parquet_bytes': os.path.getsize(pq_path) if os.path.exists(pq_path) else 0})
        json.dump(mj, open(meta_path, 'w'))
    except Exception as e:
        print('  [meta] 写统计失败: %s' % str(e)[:80], flush=True)

    # 完整度闸门：日志未取全 或 有窗口拿不到 token 映射（该窗口成交会被整体丢弃）都不发布
    complete = ((not unresolved) and (not partial) and (not missing) and rows > 50000)
    if not complete:
        print('[day %s] INCOMPLETE: unresolved=%d missing_meta=%d wins=%d/%d rows=%d -> 不发布'
              % (day, len(unresolved), len(missing), wins, len(windows), rows), flush=True)
        return False
    if PUBLISH and not BATCH_PUBLISH:
        (publish_month if MONTHLY else publish_day)(day, pq_path, meta_path)
    return True


# ---------------------------------------------------------------- GitHub 发布
def gh_token():
    t = os.environ.get('GH_TOKEN', '')
    if not t:
        raise RuntimeError('GH_TOKEN 未设置，无法发布')
    return t


def _http_to_file(url, dst, timeout=900, tries=3):
    """流式下载到文件：月度 parquet 已超 1GB，不能整块读进内存。"""
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={'User-Agent': UA})
            with urllib.request.urlopen(req, timeout=timeout) as r, open(dst, 'wb') as f:
                while True:
                    chunk = r.read(1 << 20)
                    if not chunk:
                        break
                    f.write(chunk)
            return
        except Exception as e:
            if i == tries - 1:
                raise RuntimeError('http download fail %s: %s' % (url.split('?')[0], str(e)[:200]))
            time.sleep(1.0 * (i + 1))


def gh(path, method='GET', payload=None, ctype='application/json', host=GH_API, raw=None,
       size=None):
    tok = gh_token()
    headers = {'Authorization': 'Bearer ' + tok, 'User-Agent': 'pf-chain',
               'Accept': 'application/vnd.github+json'}
    data = None
    if raw is not None:
        data = raw
        headers['Content-Type'] = ctype
        if size is not None:
            headers['Content-Length'] = str(size)
    elif payload is not None:
        data = json.dumps(payload).encode()
        headers['Content-Type'] = 'application/json'
    raw_resp = _http(host + path, data=data, headers=headers, timeout=900, tries=3,
                     method=method)
    return json.loads(raw_resp) if raw_resp else {}


try:
    from . import release_index as ri
except ImportError:
    import release_index as ri


def ensure_repo(owner, name, desc=None):
    try:
        gh('/repos/%s/%s' % (owner, name))
        return
    except Exception:
        pass
    try:
        gh('/user/repos', 'POST', {'name': name, 'private': False, 'auto_init': True,
                                   'description': desc or
                                   'Predict.fun 5m BTC Up/Down on-chain fills (monthly parquet)'})
        print('[gh] created repo %s/%s' % (owner, name), flush=True)
    except Exception as e:
        print('[gh] create repo failed: %s' % str(e)[:160], flush=True)


def _get_release(owner, name, tag, body):
    try:
        return gh('/repos/%s/%s/releases/tags/%s' % (owner, name, tag))
    except Exception:
        return gh('/repos/%s/%s/releases' % (owner, name), 'POST',
                  {'tag_name': tag, 'name': tag, 'target_commitish': 'main', 'body': body})


def _upload_asset(owner, name, rel, path):
    fn = os.path.basename(path)
    for a in rel.get('assets', []):
        if a.get('name') == fn:
            gh('/repos/%s/%s/releases/assets/%d' % (owner, name, a['id']), 'DELETE')
    q = urllib.parse.urlencode({'name': fn})
    size = os.path.getsize(path)
    with open(path, 'rb') as fh:
        gh('/repos/%s/%s/releases/%d/assets?%s' % (owner, name, rel['id'], q), 'POST',
           ctype='application/octet-stream', raw=fh, size=size,
           host='https://uploads.github.com')
    print('[gh] uploaded %s (%.1f MB)' % (fn, size / 1e6), flush=True)


def publish_day(day, pq_path, meta_path):
    """旧每日 tag 发布（仅 MONTHLY=0 兼容用；历史 tag 不再新增）。"""
    owner, name = GH_REPO.split('/')
    ensure_repo(owner, name)
    tag = 'data-' + day
    rel = _get_release(owner, name, tag,
                       'PF 5m BTC Up/Down on-chain OrderFilled fills for %s (UTC)' % day)
    for p in (pq_path, meta_path):
        if p and os.path.exists(p):
            _upload_asset(owner, name, rel, p)


def _as_large_string(tbl):
    """月度合并前把 string 列转 large_string：超 2GB offset 时 sort/concat 不溢出。"""
    import pyarrow as pa
    fields = [pa.field(f.name, pa.large_string() if pa.types.is_string(f.type) else f.type)
              for f in tbl.schema]
    if all(a.type == b.type for a, b in zip(fields, tbl.schema)):
        return tbl
    return tbl.cast(pa.schema(fields))


def _write_month_stream(sources, out_path, bucket_sec=3600):
    """按 ts 小时桶分区排序写出月度 parquet，避免整月 concat/sort 的 OOM。

    ``sources`` 为 ``[(path, bounds_or_None), ...]``；bounds 是 ``[(a, b), ...]``，
    表示从该文件中剔除 ``window ∈ [a, b)`` 的行。借助 parquet row-group 的 ts
    min/max 统计跳过不重叠的 row group，每次只在内存里排序一个小时的成交行
    （约 10 万行），保证全局 ts 有序且内存与月份长度无关。
    """
    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq

    bucket = bucket_sec
    src_info = []
    lo = hi = None
    for path, bounds in sources:
        pf = pq.ParquetFile(path)
        ts_idx = next((i for i, f in enumerate(pf.schema_arrow)
                       if f.name == 'ts'), None)
        rgs = []
        for i in range(pf.num_row_groups):
            st = pf.metadata.row_group(i).column(ts_idx).statistics if ts_idx is not None else None
            rmin, rmax = (int(st.min), int(st.max)) if (st and st.has_min_max) else (None, None)
            rgs.append((i, rmin, rmax))
            if rmin is not None:
                lo = rmin if lo is None else min(lo, rmin)
                hi = rmax if hi is None else max(hi, rmax)
        src_info.append((pf, bounds, rgs))
    if lo is None:
        raise RuntimeError('源 parquet 缺少 ts 统计，无法按桶归并')

    writer, total = None, 0
    try:
        for b0 in range((lo // bucket) * bucket, hi + 1, bucket):
            b1 = b0 + bucket
            parts = []
            for pf, bounds, rgs in src_info:
                for i, rmin, rmax in rgs:
                    if (rmax is not None and rmax < b0) or (rmin is not None and rmin >= b1):
                        continue
                    tbl = _as_large_string(pf.read_row_group(i))
                    if bounds:
                        win = tbl['window'].to_numpy()
                        keep = np.ones(tbl.num_rows, dtype=bool)
                        for a, b in bounds:
                            keep &= ~((win >= a) & (win < b))
                        tbl = tbl.filter(pa.array(keep))
                    ts = tbl['ts']
                    mask = pa.compute.and_(pa.compute.greater_equal(ts, b0),
                                           pa.compute.less(ts, b1))
                    sel = tbl.filter(mask)
                    del tbl
                    if sel.num_rows:
                        parts.append(sel)
            if not parts:
                continue
            merged = pa.concat_tables(parts, promote_options='default')
            del parts
            merged = merged.sort_by([('ts', 'ascending')])
            if writer is None:
                writer = pq.ParquetWriter(
                    out_path, merged.schema, compression='zstd', compression_level=5,
                    use_dictionary=['outcome', 'side', 'maker', 'taker'])
            writer.write_table(merged)
            total += merged.num_rows
            del merged
    finally:
        if writer is not None:
            writer.close()
    return total


def publish_month(day, pq_path, meta_path):
    """把单日 parquet 并入固定 tag 下的当月文件，覆盖上传。

    当月文件 ``pf_chain_{YYYY-MM}.parquet`` + ``meta_{YYYY-MM}.json`` 每日覆盖，
    跨月冻结；meta 的 ``days[day].complete`` 是逐日完整性凭证。先传 parquet 再传 meta，
    避免 parquet 上传失败时 meta 误报完成。
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    owner, name = GH_REPO.split('/')
    ensure_repo(owner, name)
    rel = _get_release(owner, name, PF_TAG,
                       'PF 5m BTC Up/Down on-chain OrderFilled fills (monthly files)')
    assets = {a['name']: a['browser_download_url'] for a in (rel.get('assets') or [])}
    month = ri.month_of(day)
    pq_name, meta_name = 'pf_chain_%s.parquet' % month, 'meta_%s.json' % month
    tmpdir = os.path.join(OUT_DIR, '.publish', day)
    os.makedirs(tmpdir, exist_ok=True)

    mj = {'month': month, 'tag': PF_TAG, 'days': {}}
    if meta_name in assets:
        try:
            mj = json.loads(_http(assets[meta_name], timeout=300))
            mj.setdefault('days', {})
        except Exception as e:
            print('[gh] 读取旧月度 meta 失败，按新文件重建: %s' % str(e)[:120], flush=True)
    daily_meta = json.load(open(meta_path, encoding='utf-8')) if (
        meta_path and os.path.exists(meta_path)) else {}
    mj['days'][day] = {k: daily_meta.get(k) for k in
                       ('rows', 'windows', 'windows_hit', 'logs', 'unresolved',
                        'partial', 'zero_chunks', 'parquet_bytes')}
    mj['days'][day].update({'complete': True,
                            'published_at': datetime.now(timezone.utc).isoformat()})

    d0, d1 = ri.day_bounds(day)
    sources = []
    if pq_name in assets:
        old_path = os.path.join(tmpdir, 'old_' + pq_name)
        _http_to_file(assets[pq_name], old_path)
        sources.append((old_path, [(d0, d1)]))
    sources.append((pq_path, None))
    month_pq = os.path.join(tmpdir, pq_name)
    nrows = _write_month_stream(sources, month_pq)
    month_meta = os.path.join(tmpdir, meta_name)
    with open(month_meta, 'w', encoding='utf-8') as f:
        json.dump(mj, f, ensure_ascii=False)

    _upload_asset(owner, name, rel, month_pq)
    _upload_asset(owner, name, rel, month_meta)
    print('[gh] month %s: days=%d rows=%d' % (month, len(mj['days']), nrows),
          flush=True)


def publish_month_batch(days):
    """多日补数专用：只下载/重压/上传一次月度文件，把 days 一次性并入。"""
    owner, name = GH_REPO.split('/')
    ensure_repo(owner, name)
    rel = _get_release(owner, name, PF_TAG,
                       'PF 5m BTC Up/Down on-chain OrderFilled fills (monthly files)')
    assets = {a['name']: a['browser_download_url'] for a in (rel.get('assets') or [])}
    months = sorted({ri.month_of(d) for d in days})
    print('[batch] publish %d days -> %s' % (len(days), months), flush=True)
    for month in months:
        dset = [d for d in days if ri.month_of(d) == month]
        pq_name, meta_name = 'pf_chain_%s.parquet' % month, 'meta_%s.json' % month
        tmpdir = os.path.join(OUT_DIR, '.publish', 'batch_' + month)
        os.makedirs(tmpdir, exist_ok=True)

        mj = {'month': month, 'tag': PF_TAG, 'days': {}}
        if meta_name in assets:
            try:
                mj = json.loads(_http(assets[meta_name], timeout=300))
                mj.setdefault('days', {})
            except Exception as e:
                print('[gh] 读取旧月度 meta 失败，按新文件重建: %s' % str(e)[:120], flush=True)
        bounds = [ri.day_bounds(d) for d in dset]
        for d in dset:
            daily_meta = json.load(open(os.path.join(OUT_DIR, 'meta_%s.json' % d),
                                        encoding='utf-8'))
            mj['days'][d] = {k: daily_meta.get(k) for k in
                             ('rows', 'windows', 'windows_hit', 'logs', 'unresolved',
                              'partial', 'zero_chunks', 'parquet_bytes')}
            mj['days'][d].update({'complete': True,
                                  'published_at': datetime.now(timezone.utc).isoformat()})

        sources = []
        if pq_name in assets:
            old_path = os.path.join(tmpdir, 'old_' + pq_name)
            _http_to_file(assets[pq_name], old_path)
            sources.append((old_path, bounds))
        for d in dset:
            sources.append((os.path.join(OUT_DIR, 'pf_chain_%s.parquet' % d), None))
        month_pq = os.path.join(tmpdir, pq_name)
        nrows = _write_month_stream(sources, month_pq)
        month_meta = os.path.join(tmpdir, meta_name)
        with open(month_meta, 'w', encoding='utf-8') as f:
            json.dump(mj, f, ensure_ascii=False)
        _upload_asset(owner, name, rel, month_pq)
        _upload_asset(owner, name, rel, month_meta)
        print('[batch] month %s: days=%d rows=%d' % (month, len(mj['days']), nrows),
              flush=True)


def released(day):
    """该日是否已完整发布：查月度 meta 的 days[day].complete，回退历史每日 tag。"""
    owner, name = GH_REPO.split('/')
    try:
        rel = gh('/repos/%s/%s/releases/tags/%s' % (owner, name, PF_TAG))
        assets = {a['name']: a['browser_download_url'] for a in (rel.get('assets') or [])}
        pq_name, meta_name = ri.monthly_parquet_name(day), ri.monthly_meta_name(day)
        if pq_name in assets and meta_name in assets:
            if day in ri.load_monthly_done_days(_http(assets[meta_name], timeout=120)):
                return True
    except Exception:
        pass
    try:
        rel = gh('/repos/%s/%s/releases/tags/data-%s' % (owner, name, day))
    except Exception:
        return False
    names = {a.get('name') for a in (rel.get('assets') or [])}
    return ('pf_chain_%s.parquet' % day) in names


def main():
    dates = [x.strip() for x in os.environ.get('DATES', '').split(',') if x.strip()]
    if not dates:
        s = os.environ.get('START_DATE', '')
        e = os.environ.get('END_DATE', '') or s
        if s:
            d = datetime.strptime(s, '%Y-%m-%d')
            end = datetime.strptime(e, '%Y-%m-%d')
            while d <= end:
                dates.append(d.strftime('%Y-%m-%d'))
                d += timedelta(days=1)
    if not dates:
        dates = [(datetime.now(timezone.utc) - timedelta(days=1)).strftime('%Y-%m-%d')]
    print('dates=%s publish=%d monthly=%d tag=%s out=%s'
          % (dates, PUBLISH, MONTHLY, PF_TAG, OUT_DIR), flush=True)
    t0 = time.time()
    ok = []
    skipped = 0
    for day in dates:
        try:
            if SKIP_PUBLISHED and PUBLISH and released(day):
                print('[day %s] 已有发布，跳过' % day, flush=True)
                skipped += 1
                continue
            if do_day(day):
                ok.append(day)
        except RPCQuota as e:
            print('[day %s] RPC 额度/限流不可用，停止本轮: %s' % (day, str(e)[:200]), flush=True)
            break
        except Exception as e:
            print('[day %s] FAILED: %s' % (day, str(e)[:300]), flush=True)
    if BATCH_PUBLISH and MONTHLY and PUBLISH and ok:
        publish_month_batch(ok)
    print('[all] ok=%d/%d skipped=%d %.0fs done'
          % (len(ok), len(dates), skipped, time.time() - t0), flush=True)


if __name__ == '__main__':
    sys.exit(main())
