import time, sys
t0=time.perf_counter(); N_C=10000; PBC=100
base=1700000000
engine=None
try:
    import polars as pl; engine="polars"
except Exception:
    try:
        import pyarrow as pa, pyarrow.parquet as pq; engine="pyarrow"
    except Exception:
        print("NO_ENGINE: neither polars nor pyarrow"); sys.exit(2)
print("ENGINE:",engine, f"import {time.perf_counter()-t0:.2f}s")
ts=[];sym=[]
for i in range(N_C):
    b=base+i%50*60; ts.extend(range(b,b+PBC*60,60)); sym.extend([f"OPT{i:05d}"]*PBC)
cl=[100+(t%997)*0.01 for t in ts]; vol=[float(t%13) for t in ts]
print(f"GEN_1M python-list: {time.perf_counter()-t0:.2f}s")
if engine=="polars":
    t1=time.perf_counter(); df=pl.DataFrame({"ts":ts,"symbol":sym,"close":cl,"volume":vol})
    df.write_parquet("bars_big.parquet"); print(f"WRITE_PARQUET_1M: {time.perf_counter()-t1:.2f}s")
    t2=time.perf_counter()
    ma=df.sort("ts").with_columns(pl.col("close").rolling_mean(20).over("symbol").alias("ma20"))
    print(f"ROLLING_MA20_10KCONTRACTS: {time.perf_counter()-t2:.2f}s rows={ma.height}")
    t3=time.perf_counter(); g=df.group_by("symbol").agg(pl.col("close").mean().alias("m")); print(f"GROUPBY_AVG: {time.perf_counter()-t3:.2f}s groups={g.height}")
else:
    t1=time.perf_counter(); tbl=pa.table({"ts":ts,"symbol":sym,"close":cl,"volume":vol})
    pq.write_table(tbl,"bars_big.parquet"); print(f"WRITE_PARQUET_1M: {time.perf_counter()-t1:.2f}s rows={tbl.num_rows}")
    t2=time.perf_counter(); df=pl.from_arrow(tbl) if False else None
    try:
        import pyarrow.compute as pc
        t3=time.perf_counter(); g=tbl.group_by(["symbol"]).aggregate([("close","mean")]); print(f"GROUPBY_AVG: {time.perf_counter()-t3:.2f}s rows={g.num_rows}")
    except Exception as e: print("GROUPBY_ERR",str(e)[:100])
print(f"TOTAL: {time.perf_counter()-t0:.1f}s")
