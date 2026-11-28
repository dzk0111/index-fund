#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
创业板指(399006)真实数据抓取脚本

数据源（均为真实数据，无插值）：
- PE / PB 历史序列：etf.run（页面内嵌 compressedIndexDaily，4000+ 条日度数据，2010-06 至今）
  口径为「等权滚动市盈率」，全序列自洽，网站按自己的算法算百分位。
- ROE / 股息率：蛋卷基金 index_eva/detail 接口（加权口径估值）

注意：创业板指不在中证官网 stock_zh_index_hist_csindex 支持列表，也不在
      乐咕乐股 stock_index_pe_lg 支持列表，所以之前一直没接入。
"""
import sys
import io
import os
import re
import json
import urllib.request
from datetime import datetime

# 后台运行编码修复
if sys.stdout and hasattr(sys.stdout, 'buffer'):
    if not sys.stdout.encoding or sys.stdout.encoding.lower() not in ('utf-8', 'utf8'):
        sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')
if sys.stderr and hasattr(sys.stderr, 'buffer'):
    if not sys.stderr.encoding or sys.stderr.encoding.lower() not in ('utf-8', 'utf8'):
        sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding='utf-8', errors='replace')

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
HIST_FILE = os.path.join(BASE_DIR, 'index_pe_history.json')
CONFIG_FILE = os.path.join(BASE_DIR, 'index_config.json')

SITE_ID = 'cyb'
INDEX_NAME = '创业板指'
INDEX_CODE = '399006'

ETF_RUN_URL = 'https://www.etf.run/index/SZSE/399006'
DANJUAN_URL = 'https://danjuanapp.com/djapi/index_eva/detail/SZ399006'
HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                  '(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    'Referer': 'https://danjuanapp.com/',
}


def http_get(url, timeout=90):
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode('utf-8', 'ignore')


def fetch_etf_history():
    """从 etf.run 页面内嵌数据提取创业板指完整历史 PE/PB 序列"""
    print(f'正在抓取 etf.run 历史数据: {ETF_RUN_URL}')
    raw = http_get(ETF_RUN_URL, timeout=90)
    print(f'  页面大小: {len(raw)} 字符')

    # Next.js 页面数据被双重转义，先还原
    fixed = raw.replace('\\"', '"')

    # compressedIndexDaily 里的 fieldNames + values
    m = re.search(
        r'"compressedIndexDaily":\{"asOfTradeAt":(\d+),"fieldNames":(\[.*?\]),"values":(\[.*?\]\])\}',
        fixed
    )
    if not m:
        raise RuntimeError('未能从 etf.run 页面解析出 compressedIndexDaily 数据')

    fields = json.loads(m.group(2))
    values = json.loads(m.group(3))
    print(f'  字段: {fields}')
    print(f'  历史条数: {len(values)}')

    idx = {f: i for i, f in enumerate(fields)}
    dates, pes, pbs = [], [], []
    for row in values:
        d = row[idx['date']]
        pe = row[idx['equalWeightedPeTtm']]
        pb = row[idx['equalWeightedPbTtm']]
        if not d or pe is None:
            continue
        dates.append(d)
        pes.append(round(float(pe), 2))
        pbs.append(round(float(pb), 4) if pb is not None else None)

    if not dates:
        raise RuntimeError('解析出的历史数据为空')

    print(f'  有效数据: {len(dates)} 条, {dates[0]} ~ {dates[-1]}')
    print(f'  最新 PE={pes[-1]}, PB={pbs[-1]}')
    return dates, pes, pbs


def fetch_danjuan_extra():
    """从蛋卷获取 ROE / 股息率（加权口径）"""
    print(f'正在抓取蛋卷估值补充: {DANJUAN_URL}')
    try:
        d = json.loads(http_get(DANJUAN_URL, timeout=30))
        item = d.get('data', {})
        roe = item.get('roe')
        dividend = item.get('yeild')  # 蛋卷字段名就是 yeild
        print(f'  蛋卷: PE={item.get("pe")}, PB={item.get("pb")}, '
              f'ROE={roe}, 股息率={dividend}, date={item.get("date")}')
        return roe, dividend
    except Exception as e:
        print(f'  [WARN] 蛋卷补充数据抓取失败: {e}')
        return None, None


def main():
    print('=' * 55)
    print(f'创业板指({INDEX_CODE}) 真实数据抓取  {datetime.now().strftime("%Y-%m-%d %H:%M")}')
    print('=' * 55)

    dates, pes, pbs = fetch_etf_history()
    roe, dividend = fetch_danjuan_extra()

    # 1) 更新 PE 历史文件
    with open(HIST_FILE, 'r', encoding='utf-8') as f:
        hist = json.load(f)

    hist[SITE_ID] = {
        'name': INDEX_NAME,
        'code': INDEX_CODE,
        'source': 'etf.run (equal-weighted PE TTM)',
        'dates': dates,
        'pe_values': pes,
        'latest_pe': pes[-1],
        'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
    }
    with open(HIST_FILE, 'w', encoding='utf-8') as f:
        json.dump(hist, f, ensure_ascii=False, separators=(',', ':'))
    print(f'[OK] 已写入 {HIST_FILE} ({len(dates)} 条)')

    # 2) 更新配置文件（PB/ROE/股息率）
    with open(CONFIG_FILE, 'r', encoding='utf-8') as f:
        config = json.load(f)

    config['indices'][SITE_ID] = {
        'name': INDEX_NAME,
        'code': INDEX_CODE,
        'currentPB': pbs[-1],
        'roe': roe,
        'dividendRate': dividend,
    }
    with open(CONFIG_FILE, 'w', encoding='utf-8') as f:
        json.dump(config, f, ensure_ascii=False, separators=(',', ':'))
    print(f'[OK] 已写入 {CONFIG_FILE}')

    print('=' * 55)
    print(f'[SUCCESS] 创业板指数据抓取完成：最新 {dates[-1]} PE={pes[-1]}')


if __name__ == '__main__':
    main()
