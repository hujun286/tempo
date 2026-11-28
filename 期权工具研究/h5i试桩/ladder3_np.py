import time, numpy as np
t0=time.perf_counter(); N_C=10000; PBC=100; base=1700000000
ci=np.repeat(np.arange(N_C),PBC); within=np.tile(np.arange(PBC)*60,N_C)
ts=base+(ci%50)*60+within; close=100+(ts%997)*0.01; vol=(ts%13).astype(float)
print(f"GEN_1M numpy: {time.perf_counter()-t0:.2f}s rows={len(ts)}")
m=close.reshape(N_C,PBC); t1=time.perf_counter()
c=np.cumsum(m,axis=1,dtype=np.float64); ma=(c[:,19:]-(np.pad(c[:, :-19],((0,0),(1,0)))) )/20.0
print(f"ROLLING_MA20_10KCONTRACTS(numpy): {time.perf_counter()-t1:.3f}s out={ma.shape}")
t2=time.perf_counter(); g=m.mean(axis=1); print(f"GROUPBY_AVG(numpy): {time.perf_counter()-t2:.3f}s groups={g.shape[0]}")
t3=time.perf_counter(); np.savez_compressed("bars_big.npz",ts=ts,symbol_id=ci,close=close,volume=vol); print(f"WRITE_NPZ_1M(存储替身): {time.perf_counter()-t3:.2f}s")
import os; print("NPZ_SIZE_MB:", round(os.path.getsize("bars_big.npz")/1e6,1))
print(f"TOTAL: {time.perf_counter()-t0:.1f}s")
