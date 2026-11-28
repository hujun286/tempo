// h5i-db数据库查询 v0.2 —— parquet 快速检查器（Rust 版优先）
// 用法: h5i-db数据库查询 <parquet路径> [显示行数,默认5]
// 改动史: v0.1 硬编码路径(已废弃); v0.2 命令行参数化 + schema 打印
use parquet::file::reader::{FileReader, SerializedFileReader};
use std::env;
use std::fs::File;

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        eprintln!("用法: h5i-db数据库查询 <parquet文件路径> [显示行数,默认5]");
        std::process::exit(1);
    }
    let parquet_path = &args[1];
    let show: usize = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(5);

    let file = File::open(parquet_path).expect("打开parquet文件失败，检查路径");
    let reader = SerializedFileReader::new(file).expect("解析parquet失败");

    println!("文件: {}", parquet_path);
    println!(
        "共 {} 行，{} 个行组",
        reader.metadata().file_metadata().num_rows(),
        reader.num_row_groups()
    );

    // schema 打印
    let md = reader.metadata().file_metadata();
    let schema = md.schema_descr();
    print!("字段: ");
    for i in 0..schema.num_columns() {
        let col = schema.column(i);
        print!("{}({:?}) ", col.name(), col.physical_type());
    }
    println!();

    let iter = reader.get_row_iter(None).unwrap();
    for (i, row) in iter.enumerate().take(show) {
        println!("第{}行: {}", i + 1, row.unwrap());
    }
}
