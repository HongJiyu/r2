// 使用标准库更简单的多路复用演示
async fn simple_multiplex_demo() {
    // 这只是一个演示程序的概念验证
    println!("Simple Multiplex Demo");
}

#[tokio::main]
async fn main() {
    simple_multiplex_demo().await;
}
