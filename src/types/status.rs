//! Operation and lifecycle status codes (FASTER `Status`).

#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Ok,
    Pending,
    NotFound,
    Aborted,
    OutOfMemory,
    IoError,
    Corruption,
    InvalidArgument,
}
