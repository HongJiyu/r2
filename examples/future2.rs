use std::task::{Context, Poll, Waker, RawWaker, RawWakerVTable};
use std::pin::Pin;
use std::future::Future;

// 创建一个不做任何事情的 Waker
fn noop_waker() -> Waker {
    fn clone(_: *const ()) -> RawWaker { raw_waker() }
    fn wake(_: *const ()) {}
    fn wake_by_ref(_: *const ()) {}
    fn drop(_: *const ()) {}

    fn raw_waker() -> RawWaker {
        RawWaker::new(std::ptr::null(), &RawWakerVTable::new(clone, wake, wake_by_ref, drop))
    }

    unsafe { Waker::from_raw(raw_waker()) }
}

// 用法
struct MyFuture;
impl Future for MyFuture {
    type Output = i32;
    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        println!("poll called");
        Poll::Ready(42)
    }
}

fn main() {
    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);

    let mut fut = MyFuture;
    let res = Pin::new(&mut fut).poll(&mut cx);
    println!("Poll result: {:?}", res);
}
