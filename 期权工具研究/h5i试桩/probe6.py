import time, os, shutil
t0=time.perf_counter(); import h5i_db, pyarrow as pa
print("IMPORT", f"{time.perf_counter()-t0:.2f}s")
db=h5i_db.Database("probe.db", create=True)
def mk(name, schema, sk):
    try: db.drop_table(name)
    except Exception: pass
    db.create_table(name, schema, time_column="ts", sort_key=sk)
sch=pa.schema([("ts",pa.int64()),("symbol",pa.string()),("close",pa.float64()),("volume",pa.float64())])
mk("bars", sch, ["ts"])
rows=pa.table({"ts":[1700000000+i*60 for i in range(1000)],"symbol":["au2506-C-480"]*1000,"close":[480.5+i*0.01 for i in range(1000)],"volume":[float(1000+i) for i in range(1000)]}, schema=sch)
t1=time.perf_counter(); db.append("bars",rows); print(f"WRITE_1000: {(time.perf_counter()-t1)*1000:.1f}ms")
rows2=rows.slice(0,100).set_column(0,"ts",pa.array([1700000000+2000*60+i*60 for i in range(100)],type=pa.int64()))
t1b=time.perf_counter(); db.append("bars",rows2); print(f"APPEND_100_INCR: {(time.perf_counter()-t1b)*1000:.1f}ms count:",db.sql("SELECT count(*) AS n FROM bars").to_arrow().column(0).to_pylist(),"versions:",str(db.versions("bars"))[:80])
t2=time.perf_counter(); old=db.read("bars", version=1); n1=len(old) if hasattr(old,'__len__') else old.num_rows; print(f"TIME_TRAVEL_v1 rows={n1}: {(time.perf_counter()-t2)*1000:.1f}ms")
free=shutil.disk_usage("/home").free; N=10000 if free>180_000_000 else 3000; PBC=100
print(f"BIG rows={N*PBC} free={free//1_000_000}MB")
base=1700000000; ts=[];sym=[]
for i in range(N): b=base+i%50*60; ts.extend(range(b,b+PBC*60,60)); sym.extend([f"OPT{i:05d}"]*PBC)
close=[100+(t%997)*0.01 for t in ts]
sch2=pa.schema([("ts",pa.int64()),("symbol",pa.string()),("close",pa.float64())])
tbl=pa.table({"ts":ts,"symbol":sym,"close":close}, schema=sch2)
mk("bars_big", sch2, ["symbol","ts"])
t3=time.perf_counter(); db.append("bars_big", tbl); print(f"WRITE_{N*PBC}: {time.perf_counter()-t3:.2f}s")
t4=time.perf_counter(); print("COUNT:",db.sql("SELECT count(*) AS n FROM bars_big").to_arrow().column(0).to_pylist(), f"{time.perf_counter()-t4:.2f}s")
t5=time.perf_counter(); g=db.sql("SELECT symbol, avg(close) AS m FROM bars_big GROUP BY symbol ORDER BY symbol LIMIT 2").to_arrow().to_pylist(); print(f"GROUPBY_{N}SYM: {time.perf_counter()-t5:.2f}s {g}")
try:
    t6=time.perf_counter(); rr=db.sql("SELECT symbol, ts, avg(close) OVER (PARTITION BY symbol ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS ma20 FROM bars_big LIMIT 2").to_arrow().to_pylist(); print(f"SQL_ROLLING_MA20: {time.perf_counter()-t6:.2f}s {rr}")
except Exception as e: print("ROLLING_ERR",str(e)[:160])
try:
    t7=time.perf_counter(); db.read("bars_big"); print(f"FULL_SCAN_READ_API: {time.perf_counter()-t7:.2f}s")
except Exception as e: print("READ_BIG_ERR",str(e)[:100])
sz=sum(os.path.getsize(os.path.join(r,f)) for r,d,fs in os.walk("probe.db") for f in fs); print("DB_SIZE_MB:",round(sz/1e6,1))
print(f"TOTAL: {time.perf_counter()-t0:.1f}s")
