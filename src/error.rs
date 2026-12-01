use std::fmt::Display;
pub type Result<T, E = Box<dyn std::error::Error + Send + Sync>> = std::result::Result<T, E>;
pub trait Context<T> {
    fn context(self, message: impl Display) -> Result<T>;
}
impl<T, E: Display> Context<T> for std::result::Result<T, E> {
    fn context(self, message: impl Display) -> Result<T> {
        self.map_err(|e| std::io::Error::other(format!("{message}: {e}")).into())
    }
}
impl<T> Context<T> for Option<T> {
    fn context(self, message: impl Display) -> Result<T> {
        self.ok_or_else(|| std::io::Error::other(message.to_string()).into())
    }
}
#[macro_export]
macro_rules! err { ($($arg:tt)*) => { std::io::Error::other(format!($($arg)*)) }; }
#[macro_export]
macro_rules! bail { ($($arg:tt)*) => { return Err($crate::err!($($arg)*).into()) }; }
#[macro_export]
macro_rules! ensure { ($condition:expr, $($arg:tt)*) => { if !$condition { $crate::bail!($($arg)*); } }; }
