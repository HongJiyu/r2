use chrono::{FixedOffset, Local, Utc};

fn main() {
    let now = Local::now();
    println!("{}", now.format("%Y-%m-%d %H:%M:%S")); // 2026-01-20 08:30:45
    // 转本地时区
    // let local_time = utc_time.with_timezone(&Local);
}
