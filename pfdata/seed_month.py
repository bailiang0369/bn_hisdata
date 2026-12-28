"""把历史每日 tag（data-YYYY-MM-DD）合并成固定月度 tag 的首个月度资产。

用途：月度发布上线前的月份（历史每日 tag 已存在、但月度 tag 下还没有对应文件）做一次
一次性引导，产出与 ``daily.publish_month`` 相同格式的 ``pf_chain_{YYYY-MM}.parquet`` +
``meta_{YYYY-MM}.json``（逐日排序、``days[day].complete=True``），之后日常更新仍由
``daily.publish_month`` 覆盖写入。

环境变量：
  MONTH    目标月份 YYYY-MM（必填）
  GH_REPO  发布仓库（默认 bailiang0369/pf-chain-data）
  PF_TAG   月度 tag（默认 pf-chain-v1）
  OUT_DIR  临时目录（默认 /kaggle/working/pf_seed）
"""
import json
import os
import urllib.request
from datetime import datetime, timezone

try:
    from . import daily
    from . import release_index as ri
except ImportError:
    import daily
    import release_index as ri


def _list_releases(owner, name):
    out, page = [], 1
    while True:
        rels = daily.gh('/repos/%s/%s/releases?per_page=100&page=%d' % (owner, name, page))
        if not rels:
            break
        out.extend(rels)
        if len(rels) < 100:
            break
        page += 1
    return out


def _download(url, dest):
    raw = daily._http(url, timeout=600)
    with open(dest, 'wb') as f:
        f.write(raw)
    return dest


def main():
    month = os.environ['MONTH'].strip()
    out_dir = os.environ.get('OUT_DIR', '/kaggle/working/pf_seed')
    os.makedirs(out_dir, exist_ok=True)
    owner, name = daily.GH_REPO.split('/')

    rels = _list_releases(owner, name)
    days = []
    for r in rels:
        tag = r.get('tag_name', '')
        if tag.startswith('data-') and tag[5:12] == month:
            names = {a['name'] for a in (r.get('assets') or [])}
            d = tag[5:]
            if ('pf_chain_%s.parquet' % d) in names and ('meta_%s.json' % d) in names:
                days.append(d)
    days = sorted(set(days))
    if not days:
        raise SystemExit('没有找到 %s 的完整每日 tag' % month)
    print('[seed] month=%s days=%d %s..%s' % (month, len(days), days[0], days[-1]), flush=True)

    urls = {}
    for r in rels:
        tag = r.get('tag_name', '')
        if tag.startswith('data-') and tag[5:] in days:
            urls[tag[5:]] = {a['name']: a['browser_download_url'] for a in (r.get('assets') or [])}

    import pyarrow as pa
    import pyarrow.parquet as pq

    pq_name, meta_name = 'pf_chain_%s.parquet' % month, 'meta_%s.json' % month
    month_pq = os.path.join(out_dir, pq_name)
    writer = None
    schema = None
    mj = {'month': month, 'tag': daily.PF_TAG, 'days': {}}
    for i, d in enumerate(days, 1):
        day_pq = os.path.join(out_dir, 'pf_chain_%s.parquet' % d)
        day_meta = os.path.join(out_dir, 'meta_%s.json' % d)
        _download(urls[d]['pf_chain_%s.parquet' % d], day_pq)
        _download(urls[d]['meta_%s.json' % d], day_meta)
        tbl = pq.read_table(day_pq)
        tbl = tbl.sort_by([('ts', 'ascending')])
        if writer is None:
            schema = tbl.schema
            writer = pq.ParquetWriter(month_pq, schema, compression='zstd',
                                      compression_level=5,
                                      use_dictionary=['outcome', 'side', 'maker', 'taker'])
        elif tbl.schema != schema:
            tbl = tbl.cast(schema)
        writer.write_table(tbl)
        dm = json.load(open(day_meta, encoding='utf-8'))
        missing = dm.get('missing') or []
        mj['days'][d] = {
            'rows': tbl.num_rows,
            'windows': dm.get('windows'),
            'windows_hit': dm.get('windows_hit'),
            'logs': dm.get('logs'),
            'unresolved': dm.get('unresolved', len(missing)),
            'partial': bool(dm.get('partial', False)),
            'zero_chunks': dm.get('zero_chunks'),
            'parquet_bytes': os.path.getsize(day_pq),
            'complete': not missing,
            'published_at': datetime.now(timezone.utc).isoformat(),
            'source_tag': 'data-%s' % d,
        }
        os.remove(day_pq)
        os.remove(day_meta)
        print('  [%d/%d] %s rows=%d missing=%d' % (i, len(days), d, tbl.num_rows, len(missing)),
              flush=True)
    if writer is not None:
        writer.close()
    month_meta = os.path.join(out_dir, meta_name)
    with open(month_meta, 'w', encoding='utf-8') as f:
        json.dump(mj, f, ensure_ascii=False)
    print('[seed] merged %s: days=%d size=%.1f MB'
          % (month, len(mj['days']), os.path.getsize(month_pq) / 1e6), flush=True)

    rel = daily._get_release(owner, name, daily.PF_TAG,
                             'PF 5m BTC Up/Down on-chain OrderFilled fills (monthly files)')
    daily._upload_asset(owner, name, rel, month_pq)
    daily._upload_asset(owner, name, rel, month_meta)
    print('[seed] uploaded %s + %s to %s' % (pq_name, meta_name, daily.PF_TAG), flush=True)


if __name__ == '__main__':
    main()
