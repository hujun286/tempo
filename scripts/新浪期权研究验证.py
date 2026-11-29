#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
新浪期权·研究型精准验证 v0.1（2026-11-29）
依据: akshare option_finance_sina.py / option_commodity_sina.py 成熟实现 + jisilu 社区实测
铁律: 全套浏览器头(Referer=stock.finance.sina.com.cn), 间隔1.2s, 总请求≤8, 不盲试
"""
import json, time, pathlib
import requests

OUT = pathlib.Path("/home/z/my-project/zhipu6工作仓/数据样本/国内/期权研究验证_20261129")
OUT.mkdir(parents=True, exist_ok=True)
S = requests.Session()
H = {
    "Accept": "*/*",
    "Accept-Encoding": "gzip, deflate, br",
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
    "Cache-Control": "no-cache",
    "Connection": "keep-alive",
    "Host": "hq.sinajs.cn",
    "Pragma": "no-cache",
    "Referer": "https://stock.finance.sina.com.cn/",
    "sec-ch-ua": '" Not;A Brand";v="99", "Google Chrome";v="97", "Chromium";v="97"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Windows"',
    "Sec-Fetch-Dest": "script",
    "Sec-Fetch-Mode": "no-cors",
    "Sec-Fetch-Site": "cross-site",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/97.0.4692.71 Safari/537.36",
}
H2 = dict(H); H2.pop("Host")

def probe(name, url, host_h=True):
    time.sleep(1.2)
    try:
        r = S.get(url, headers=H if host_h else H2, timeout=12)
        txt = r.content.decode("gbk", errors="replace")
        ok = bool(txt.strip() and '=""' not in txt and txt.strip() != "")
        print(f"[{'有货' if ok else '空值'}] {name}: {txt[:120]}")
        (OUT / f"{name}.txt").write_text(txt, encoding="utf-8")
        return txt
    except Exception as e:
        print(f"[异常] {name}: {str(e)[:80]}")
        (OUT / f"{name}_异常.txt").write_text(str(e), encoding="utf-8")
        return ""

# 1) ETF期权到期月份列表（50ETF）
probe("1_到期月份_50ETF",
      "https://stock.finance.sina.com.cn/futures/api/openapi.php/StockOptionService.getStockName?exchange=null&cate=50ETF", host_h=False)
# 2) 认购合约代码列表（最近月 2612）——akshare: OP_UP_{underlying}{月4位}
probe("2_认购代码列表_OP_UP_5100502612",
      "https://hq.sinajs.cn/list=OP_UP_5100502612")
# 3) 认沽代码列表
probe("3_认沽代码列表_OP_DOWN_5100502612",
      "https://hq.sinajs.cn/list=OP_DOWN_5100502612")
# 4) 单合约44字段行情（用步骤2返回的第一个真实代码动态取）
codes = ""
t2 = (OUT / "2_认购代码列表_OP_UP_5100502612.txt").read_text(encoding="utf-8")
if '="' in t2 and '=""' not in t2:
    inner = t2[t2.find('"') + 1:t2.rfind('"')]
    codes = [c for c in inner.split(",") if c.strip()]
    print(f"    → 解析到 {len(codes)} 个认购合约代码, 首={codes[:2]}")
if codes:
    probe("4_单合约44字段_CON_OP", f"https://hq.sinajs.cn/list=CON_OP_{codes[0]}")
# 5) 商品期权T型报价全表（黄金 au_o/shfe, 主力月 2712）
probe("5_商品期权T型报价_黄金",
      "https://stock.finance.sina.com.cn/futures/api/openapi.php/OptionService.getOptionData?type=futures&product=au_o&exchange=shfe&pinzhong=au2712", host_h=False)
# 6) 中金所股指期权 etag P_OP_（周六可能空，周一盘中终审）
probe("6_中金所_P_OP_etag_io2712C3900",
      "https://hq.sinajs.cn/etag.php?list=P_OP_io2712C3900")
# 7) 中金所 P_OP_ 备选命名
probe("7_中金所_P_OP_etag_IO2712-C-3900",
      "https://hq.sinajs.cn/etag.php?list=P_OP_IO2712-C-3900")
print("\n原始响应已存:", OUT)
