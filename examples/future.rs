use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

struct HelloFuture {
    flag: bool,
}

impl Future for HelloFuture {
    type Output = &'static str;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        println!("Polling HelloFuture");
        // if self.flag {
        return Poll::Ready("Hello World");
        // } else {
        //     return Poll::Pending;
        // }
    }
}

#[tokio::main]
async fn main() {
    let fut = HelloFuture { flag: false };
    let result = fut.await;
    println!("{}", result); // 打印 "Hello World"
}
