import time, random, sys
t0=time.perf_counter(); import h5i_db; print("IMPORT_OK", h5i_db.__version__ if hasattr(h5i_db,'__version__') else 0.16, f"{time.perf_counter()-t0:.2f}s")
DBP="/home/z/my-project/期权工具研究/h5i试桩/probe.db"
db=h5i_db.Database(DBP, create=True); print("DB_CREATE_OK")
def show(r):
    for a in ("to_pylist","rows","to_arrow","num_rows","df","collect"):
        try:
            v=getattr(r,a); v=v() if callable(v) else v
            return f"{type(r).__name__}.{a} -> {str(v)[:220]}"
        except Exception: pass
    return f"{type(r).__name__}: {str(r)[:220]}"
random.seed(7)
rows=[{"ts":1700000000+i*60,"symbol":"au2506-C-480","open":480+i*0.01,"high":481+i*0.01,"low":479.5,"close":480.5+i*0.01,"volume":float(1000+i)} for i in range(1000)]
t1=time.perf_counter(); ok=None
try: db.append("bars",rows); ok="list_dict"
except Exception as e:
    print("APPEND_LIST_FAIL",str(e)[:150])
    try:
        import pyarrow as pa
        db.append("bars",pa.table({"ts":[r["ts"] for r in rows],"symbol":[r["symbol"] for r in rows],"close":[r["close"] for r in rows],"volume":[r["volume"] for r in rows]})); ok="arrow_table"
    except Exception as e2: print("APPEND_ARROW_FAIL",str(e2)[:150])
print(f"WRITE_1000 via {ok}: {time.perf_counter()-t1:.3f}s")
t2=time.perf_counter()
try: print("COUNT:", show(db.sql("SELECT count(*) AS n FROM bars")))
except Exception as e: print("SQL_COUNT_ERR",str(e)[:180])
try: print("BY_TS:", show(db.sql("SELECT ts, close FROM bars WHERE ts>=1700000600 ORDER BY ts LIMIT 4")))
except Exception as e: print("SQL_TS_ERR",str(e)[:180])
print(f"READ_BACK: {time.perf_counter()-t2:.3f}s")
import shutil; free=shutil.disk_usage("/home").free
N=10000 if free>150_000_000 else 2000; PBC=100
print(f"BIG_BENCH rows={N*PBC} (free={free//1_000_000}MB)")
base=1700000000
ts=[];sym=[]
for i in range(N): b=base+i%50*60; ts.extend(range(b,b+PBC*60,60)); sym.extend([f"OPT{i:05d}"]*PBC)
close=[100+(t%997)*0.01 for t in ts]
t3=time.perf_counter()
try:
    import pyarrow as pa
    tbl=pa.table({"ts":ts,"symbol":sym,"close":close})
    t4=time.perf_counter(); db.append("bars_big",tbl); wt=time.perf_counter()-t4
    print(f"WRITE_{N*PBC}: {wt:.2f}s")
    t5=time.perf_counter(); print("GROUPBY:", show(db.sql("SELECT symbol, avg(close) AS m FROM bars_big GROUP BY symbol LIMIT 2"))); print(f"GROUPBY_{N}SYM: {time.perf_counter()-t5:.2f}s")
    try:
        t6=time.perf_counter(); print("ROLLING:", show(db.sql("SELECT symbol, ts, avg(close) OVER (PARTITION BY symbol ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS ma20 FROM bars_big LIMIT 2"))); print(f"SQL_ROLLING: {time.perf_counter()-t6:.2f}s")
    except Exception as e: print("SQL_ROLLING_ERR",str(e)[:150])
except Exception as e: print("BIG_ERR",type(e).__name__,str(e)[:200])
try:
    import polars as pl
    t7=time.perf_counter(); df=pl.DataFrame({"symbol":sym,"ts":ts,"close":close})
    df.sort("ts").with_columns(pl.col("close").rolling_mean(20).over("symbol").alias("ma20"))
    print(f"POLARS_1M_ROLLING: {time.perf_counter()-t7:.2f}s")
except Exception as e: print("POLARS_SKIP",str(e)[:80])
import os
try: print("DB_SIZE_MB:", round(sum(os.path.getsize(os.path.join(r,f)) for r,d,fs in os.walk("/home/z/my-project/期权工具研究/h5i试桩/probe.db") for f in d or fs if os.path.isfile(os.path.join(r,f)))/1e6,1))
except Exception: pass
print(f"TOTAL: {time.perf_counter()-t0:.1f}s")
