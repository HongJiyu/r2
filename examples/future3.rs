use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
    time::Duration,
};

use tokio::task::JoinSet;

// 一个 Future，它会在外部事件触发后完成
struct EventFuture {
    state: Arc<Mutex<bool>>,          // true 表示事件已触发
    waker: Arc<Mutex<Option<Waker>>>, // 保存 waker
}

impl EventFuture {
    fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(false)),
            waker: Arc::new(Mutex::new(None)),
        }
    }

    fn shared(&self) -> (Arc<Mutex<bool>>, Arc<Mutex<Option<Waker>>>) {
        (self.state.clone(), self.waker.clone())
    }
}

impl Future for EventFuture {
    type Output = &'static str;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        println!("poll function has been called");
        let state = self.state.lock().unwrap();
        if *state {
            println!("future ready");
            Poll::Ready("future ready")
        } else {
            println!("future pending");
            // 保存 waker，等外部 trigger 时唤醒
            *self.waker.lock().unwrap() = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

#[tokio::main]
async fn main() {
    let event_future = EventFuture::new();
    let (state, waker_storage) = event_future.shared();
    let mut tasks = JoinSet::new();

    tasks.spawn(event_future);

    tasks.spawn(async move {
        tokio::time::sleep(Duration::from_secs(2)).await;
        println!("triggering start...");
        let mut state = state.lock().unwrap();
        *state = true;
        if let Some(waker) = waker_storage.lock().unwrap().take() {
            waker.wake();
        }
        println!("invoke wake function");

        // JoinSet必须存放相同返回值的future
        ""
    });

    while let Some(res) = tasks.join_next().await {
        println!("{:?}", res);
    }
}
