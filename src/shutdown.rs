use std::sync::atomic::{AtomicBool, Ordering};
static STOP: AtomicBool = AtomicBool::new(false);
#[cfg(windows)]
unsafe extern "system" fn handler(event: u32) -> i32 {
    if event == 0 || event == 1 {
        STOP.store(true, Ordering::SeqCst);
        1
    } else {
        0
    }
}
#[cfg(unix)]
extern "C" fn handler(_: libc::c_int) {
    STOP.store(true, Ordering::SeqCst);
}
pub async fn ctrl_c() {
    #[cfg(windows)]
    // SAFETY: handler has the Windows callback ABI and only sets a static atomic.
    unsafe {
        windows_sys::Win32::System::Console::SetConsoleCtrlHandler(Some(handler), 1);
    }
    #[cfg(unix)]
    // SAFETY: the signal handler only sets a lock-free atomic and remains valid forever.
    unsafe {
        libc::signal(libc::SIGINT, handler as *const () as libc::sighandler_t);
    }
    while !STOP.load(Ordering::SeqCst) {
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}
