import time, os, shutil
t0=time.perf_counter(); import h5i_db, pyarrow as pa
print("IMPORT", h5i_db.__version__ if hasattr(h5i_db,'__version__') else "", f"{time.perf_counter()-t0:.2f}s")
DBP="probe.db"
db=h5i_db.Database(DBP, create=True)
schema=pa.schema([("ts",pa.int64()),("symbol",pa.string()),("open",pa.float64()),("high",pa.float64()),("low",pa.float64()),("close",pa.float64()),("volume",pa.float64())])
try:
    db.drop_table("bars")
except Exception: pass
db.create_table("bars", schema, time_column="ts")
rows=pa.table({"ts":[1700000000+i*60 for i in range(1000)],"symbol":["au2506-C-480"]*1000,"open":[480+i*0.01 for i in range(1000)],"high":[481+i*0.01 for i in range(1000)],"low":[479.5]*1000,"close":[480.5+i*0.01 for i in range(1000)],"volume":[float(1000+i) for i in range(1000)]}, schema=schema)
t1=time.perf_counter(); db.append("bars",rows); print(f"WRITE_1000: {time.perf_counter()-t1:.3f}s tables={db.tables()}")
t2=time.perf_counter()
print("COUNT:", db.sql("SELECT count(*) AS n, min(close) AS lo, max(close) AS hi FROM bars").to_arrow()[:2])
print("BY_TS:", db.sql("SELECT ts, close FROM bars WHERE ts>=1700000600 ORDER BY ts LIMIT 3").to_arrow())
print(f"READ_BACK(sql): {time.perf_counter()-t2:.3f}s")
t2b=time.perf_counter(); r=db.read("bars"); n=len(r) if hasattr(r,'__len__') else "?" ; print(f"READ(api) rows={n}: {time.perf_counter()-t2b:.3f}s")
try:
    t2c=time.perf_counter(); db.append("bars", rows.slice(0,100)); print(f"APPEND_100_MORE: {time.perf_counter()-t2c:.3f}s count_now:", db.sql("SELECT count(*) AS n FROM bars").to_arrow()); print("VERSIONS:", db.versions("bars")[:5]); t2d=time.perf_counter(); old=db.read("bars", version=1); print(f"TIME_TRAVEL v1 rows={len(old) if hasattr(old,'__len__') else '?'}: {time.perf_counter()-t2d:.3f}s")
except Exception as e: print("TT_ERR", str(e)[:150])
free=shutil.disk_usage("/home").free; N=10000 if free>180_000_000 else 3000; PBC=100
print(f"BIG rows={N*PBC} free={free//1_000_000}MB")
base=1700000000; ts=[];sym=[]
for i in range(N): b=base+i%50*60; ts.extend(range(b,b+PBC*60,60)); sym.extend([f"OPT{i:05d}"]*PBC)
close=[100+(t%997)*0.01 for t in ts]
sch2=pa.schema([("ts",pa.int64()),("symbol",pa.string()),("close",pa.float64())])
tbl=pa.table({"ts":ts,"symbol":sym,"close":close}, schema=sch2)
try:
    db.drop_table("bars_big")
except Exception: pass
db.create_table("bars_big", sch2, time_column="ts")
t3=time.perf_counter(); db.append("bars_big", tbl); print(f"WRITE_{N*PBC}_arrow: {time.perf_counter()-t3:.2f}s")
t4=time.perf_counter(); res=db.sql(f"SELECT count(*) AS n FROM bars_big").to_arrow(); print("COUNT_BIG:",res)
t5=time.perf_counter(); g=db.sql("SELECT symbol, avg(close) AS m FROM bars_big GROUP BY symbol ORDER BY symbol LIMIT 3").to_arrow(); print(f"GROUPBY_{N}SYM: {time.perf_counter()-t5:.2f}s sample={g}")
try:
    t6=time.perf_counter(); rr=db.sql("SELECT symbol, ts, avg(close) OVER (PARTITION BY symbol ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS ma20 FROM bars_big LIMIT 3").to_arrow(); print(f"SQL_ROLLING_MA20: {time.perf_counter()-t6:.2f}s sample={rr}")
except Exception as e: print("ROLLING_ERR", str(e)[:160])
try:
    t7=time.perf_counter(); af=db.sql("SELECT b.symbol, b.ts, b.close FROM bars_big b ASOF JOIN bars b2 ON b2.ts <= b.ts MATCH_CONDITION (b2.symbol='au2506-C-480') LIMIT 2").to_arrow(); print(f"ASOF_TRY: {time.perf_counter()-t7:.2f}s {af}")
except Exception as e: print("ASOF_ERR", str(e)[:160])
sz=sum(os.path.getsize(os.path.join(r,f)) for r,d,fs in os.walk(DBP) for f in fs); print("DB_SIZE_MB:", round(sz/1e6,1))
print(f"TOTAL: {time.perf_counter()-t0:.1f}s")
