//! Zero-overhead compile-time optional structured tracing helpers.
//!
//! When the `tracing` Cargo feature is enabled, these macros forward to
//! `tracing::{warn!, info!, debug!}` with `target: "raster"`. When disabled
//! (the default), they compile to zero instructions while consuming field
//! expressions cleanly so `-D warnings` never reports unused bindings.

#[cfg(not(feature = "tracing"))]
macro_rules! trace_consume {
    ($key:ident = %$val:expr, $($rest:tt)*) => {{
        let _ = &$val;
        $crate::common::observe::trace_consume!($($rest)*);
    }};
    ($key:ident = ?$val:expr, $($rest:tt)*) => {{
        let _ = &$val;
        $crate::common::observe::trace_consume!($($rest)*);
    }};
    ($key:ident = $val:expr, $($rest:tt)*) => {{
        let _ = &$val;
        $crate::common::observe::trace_consume!($($rest)*);
    }};
    ($msg:literal $(, $arg:expr)* $(,)?) => {{
        $(let _ = &$arg;)*
    }};
    () => {{}};
}

#[cfg(feature = "tracing")]
macro_rules! trace_warn {
    ($($tt:tt)*) => {{
        ::tracing::warn!(target: "raster", $($tt)*);
    }};
}

#[cfg(not(feature = "tracing"))]
macro_rules! trace_warn {
    ($($tt:tt)*) => {{
        $crate::common::observe::trace_consume!($($tt)*);
    }};
}

#[cfg(feature = "tracing")]
macro_rules! trace_info {
    ($($tt:tt)*) => {{
        ::tracing::info!(target: "raster", $($tt)*);
    }};
}

#[cfg(not(feature = "tracing"))]
macro_rules! trace_info {
    ($($tt:tt)*) => {{
        $crate::common::observe::trace_consume!($($tt)*);
    }};
}

#[cfg(feature = "tracing")]
macro_rules! trace_debug {
    ($($tt:tt)*) => {{
        ::tracing::debug!(target: "raster", $($tt)*);
    }};
}

#[cfg(not(feature = "tracing"))]
macro_rules! trace_debug {
    ($($tt:tt)*) => {{
        $crate::common::observe::trace_consume!($($tt)*);
    }};
}

#[cfg(not(feature = "tracing"))]
pub(crate) use trace_consume;
pub(crate) use {trace_debug, trace_info, trace_warn};
