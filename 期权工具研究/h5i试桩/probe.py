import time, random, sys
t0=time.perf_counter()
import h5i_db
print("IMPORT_OK", getattr(h5i_db,"__version__","?"), f"{time.perf_counter()-t0:.2f}s")
print("TOP:", [x for x in dir(h5i_db) if not x.startswith("_")][:20])
DBP="/home/z/my-project/期权工具研究/h5i试桩/probe.db"
db=h5i_db.Database(DBP); print("DB_OK")
meths=[x for x in dir(db) if not x.startswith("_")]; print("DB_METHODS:", meths)
import inspect
try: print("APPEND_SIG:", inspect.signature(db.append))
except Exception as e: print("SIG_ERR", e)
random.seed(7)
# --- 1000 根合成 bar 写入读回 ---
rows=[{"ts":1700000000+i*60,"symbol":"au2506-C-480","open":480+i*0.01,"high":481+i*0.01,"low":479.5,"close":480.5+i*0.01,"volume":1000+i} for i in range(1000)]
t1=time.perf_counter()
ok=None
for desc,call in [("list_dict",lambda: db.append("bars",rows))]:
    try: call(); ok=desc; break
    except Exception as e: print("APPEND_FAIL",desc,type(e).__name__,str(e)[:150])
print("WRITE_1000:",ok,f"{time.perf_counter()-t1:.3f}s")
t2=time.perf_counter()
try:
    r=db.sql("SELECT count(*) AS n FROM bars"); print("READ_COUNT:",r)
    r2=db.sql("SELECT * FROM bars WHERE ts>=1700000600 AND ts<=1700000800 ORDER BY ts LIMIT 5"); print("READ_BY_TS_OK rows:",len(r2) if hasattr(r2,'__len__') else r2)
except Exception as e: print("SQL_ERR",type(e).__name__,str(e)[:200])
print(f"READ_BACK: {time.perf_counter()-t2:.3f}s")
# --- 1万合约×100根=100万行基准 ---
N_C=10000; PBC=100
syms=[f"OPT{i:05d}" for i in range(N_C)]
t3=time.perf_counter()
try:
    import pyarrow as pa
    base=1700000000; ts=[];sym=[];cl=[];vol=[]
    for i in range(N_C):
        b=base+i%50*60
        ts.extend(range(b,b+PBC*60,60)); sym.extend([syms[i]]*PBC)
    cl=[100+ (t%997)*0.01 for t in ts]; vol=[float(t%13) for t in ts]
    tbl=pa.table({"ts":ts,"symbol":sym,"close":cl,"volume":vol})
    print(f"GEN_1M_arrow: {time.perf_counter()-t3:.2f}s rows={tbl.num_rows}")
    t4=time.perf_counter(); db.append("bars_big",tbl); print(f"WRITE_1M: {time.perf_counter()-t4:.2f}s")
    t5=time.perf_counter(); r=db.sql("SELECT symbol, avg(close) AS m FROM bars_big GROUP BY symbol LIMIT 3"); print(f"GROUPBY_10K: {time.perf_counter()-t5:.2f}s")
    try:
        t6=time.perf_counter(); r2=db.sql("SELECT symbol, ts, avg(close) OVER (PARTITION BY symbol ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS ma20 FROM bars_big LIMIT 3"); print(f"ROLLING_MA20: {time.perf_counter()-t6:.2f}s OK")
    except Exception as e: print("ROLLING_ERR",str(e)[:120])
except Exception as e:
    print("BIG_BENCH_ERR",type(e).__name__,str(e)[:200])
# --- polars 对照 ---
try:
    import polars as pl
    t7=time.perf_counter(); df=pl.DataFrame({"symbol":sym,"ts":ts,"close":cl})
    ma=df.sort("ts").with_columns(pl.col("close").rolling_mean(20).over("symbol").alias("ma20"))
    print(f"POLARS_1M_ROLLING_MA20: {time.perf_counter()-t7:.2f}s")
except Exception as e: print("POLARS_SKIP",type(e).__name__)
print(f"TOTAL: {time.perf_counter()-t0:.1f}s")
