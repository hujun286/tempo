// 微型基准：polars 生成 100 万行分钟 bar（1 万合约 × 100 根）→ parquet → 分组滚动均线 / 全表排序
use polars::prelude::*;
use std::io::{BufRead, BufReader};
use std::time::Instant;

fn rss_kb() -> f64 {
    // 粗略内存感受：读 /proc/self/status 的 VmRSS
    if let Ok(f) = std::fs::File::open("/proc/self/status") {
        for line in BufReader::new(f).lines().flatten() {
            if let Some(v) = line.strip_prefix("VmRSS:") {
                return v.trim().trim_end_matches("kB").trim().parse().unwrap_or(0.0);
            }
        }
    }
    0.0
}

fn lcg(state: &mut u64) -> u64 {
    *state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
    *state >> 33
}

fn main() -> PolarsResult<()> {
    let out_dir = "/home/z/my-project/期权工具研究/基准数据";
    std::fs::create_dir_all(out_dir).unwrap();
    let parquet_path = format!("{out_dir}/bars_100万行.parquet");

    // ---------- 1) 生成 1万合约 × 100根 = 100万行 ----------
    let t0 = Instant::now();
    let (n_contracts, n_bars) = (10_000usize, 100usize);
    let base_ts: i64 = 29_700_000; // epoch 分钟，任意基准
    let mut ts = Vec::with_capacity(n_contracts * n_bars);
    let mut contract: Vec<String> = Vec::with_capacity(n_contracts * n_bars);
    let mut open = Vec::with_capacity(n_contracts * n_bars);
    let mut high = Vec::with_capacity(n_contracts * n_bars);
    let mut low = Vec::with_capacity(n_contracts * n_bars);
    let mut close = Vec::with_capacity(n_contracts * n_bars);
    let mut volume = Vec::with_capacity(n_contracts * n_bars);
    let mut seed: u64 = 42;
    for i in 0..n_contracts {
        let cid = format!("C{i:05}");
        let base_px = 90.0 + (i % 500) as f64 * 0.2;
        for j in 0..n_bars {
            let c = base_px + j as f64 * 0.01 + (lcg(&mut seed) % 100) as f64 * 0.01;
            let o = c - (lcg(&mut seed) % 50) as f64 * 0.01;
            let h = c + (lcg(&mut seed) % 80) as f64 * 0.01;
            let l = o - (lcg(&mut seed) % 80) as f64 * 0.01;
            ts.push(base_ts + j as i64);
            contract.push(cid.clone());
            open.push(o);
            high.push(h);
            low.push(l);
            close.push(c);
            volume.push((lcg(&mut seed) % 5000 + 1) as i64);
        }
    }
    let mut df = df![
        "ts" => ts,
        "contract" => contract,
        "open" => open,
        "high" => high,
        "low" => low,
        "close" => close,
        "volume" => volume,
    ]?;
    let gen_s = t0.elapsed().as_secs_f64();
    println!("GEN\trows={}\t{gen_s:.3}s\trss_after={:.0}MB", df.height(), rss_kb() / 1024.0);

    // ---------- 2) 写 parquet（唯一事实层） ----------
    let t1 = Instant::now();
    let f = std::fs::File::create(&parquet_path)?;
    ParquetWriter::new(f).finish(&mut df)?;
    let w_s = t1.elapsed().as_secs_f64();
    let fsz_mb = std::fs::metadata(&parquet_path).map(|m| m.len() as f64 / 1048576.0).unwrap_or(0.0);
    println!("PARQUET_WRITE\trows={}\t{w_s:.3}s\tfile={fsz_mb:.1}MB", df.height());

    // ---------- 3) 基准A：按合约分组滚动 20 根均线 ----------
    let t2 = Instant::now();
    let opts = RollingOptionsFixedWindow { window_size: 20, min_periods: 20, ..Default::default() };
    let out = df
        .clone()
        .lazy()
        .group_by([col("contract")])
        .agg([col("close").rolling_mean(opts.clone()).alias("ma20")])
        .explode(["ma20"])
        .collect()?;
    let ma_s = t2.elapsed().as_secs_f64();
    println!(
        "BENCH_MA20_GROUP\trows_out={}\t{ma_s:.3}s\trss_after={:.0}MB",
        out.height(),
        rss_kb() / 1024.0
    );

    // ---------- 4) 基准B：全表按 ts 排序 ----------
    let t3 = Instant::now();
    let sorted = df
        .clone()
        .lazy()
        .sort(["ts"], SortMultipleOptions::default())
        .collect()?;
    let sort_s = t3.elapsed().as_secs_f64();
    println!(
        "BENCH_SORT_TS\trows={}\t{sort_s:.3}s\trss_after={:.0}MB",
        sorted.height(),
        rss_kb() / 1024.0
    );

    // ---------- 5) parquet 读回（附赠） ----------
    let t4 = Instant::now();
    let back = ParquetReader::new(std::fs::File::open(&parquet_path)?).finish()?;
    let r_s = t4.elapsed().as_secs_f64();
    println!("PARQUET_READ\trows={}\t{r_s:.3}s", back.height());

    println!("SUMMARY_POLARS\tgen={gen_s:.3}\twrite={w_s:.3}\tma20={ma_s:.3}\tsort={sort_s:.3}\tread={r_s:.3}");
    Ok(())
}
