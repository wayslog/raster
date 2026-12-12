//! Zero-overhead compile-time optional structured tracing helpers.
//!
//! When the `tracing` Cargo feature is enabled, these macros forward to
//! `tracing::{warn!, info!, debug!}` with `target: "rasterkv"`. When disabled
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
        ::tracing::warn!(target: "rasterkv", $($tt)*);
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
        ::tracing::info!(target: "rasterkv", $($tt)*);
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
        ::tracing::debug!(target: "rasterkv", $($tt)*);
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

#[cfg(test)]
mod tests {
    #[test]
    fn trace_macros_compile_and_consume_fields_without_feature() {
        let count = 7u64;
        let label = "ok";
        super::trace_warn!(count = count, label = %label, pair = ?(1, 2), "warn event");
        super::trace_info!(count = count, "info event");
        super::trace_debug!(label = %label, "debug event");
    }

    #[cfg(feature = "tracing")]
    #[test]
    fn tracing_macros_emit_structured_fields_and_levels() {
        use std::collections::BTreeMap;
        use std::sync::{Arc, Mutex};
        use tracing::field::{Field, Visit};
        use tracing::span::{Attributes, Id, Record};
        use tracing::{Event, Level, Metadata, Subscriber};

        #[derive(Default)]
        struct FieldVisitor(BTreeMap<String, String>);

        impl Visit for FieldVisitor {
            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                self.0
                    .insert(field.name().to_string(), format!("{value:?}"));
            }

            fn record_u64(&mut self, field: &Field, value: u64) {
                self.0.insert(field.name().to_string(), value.to_string());
            }

            fn record_str(&mut self, field: &Field, value: &str) {
                self.0.insert(field.name().to_string(), value.to_string());
            }
        }

        type Captured = (Level, String, BTreeMap<String, String>);

        struct CaptureSubscriber(Arc<Mutex<Vec<Captured>>>);

        impl Subscriber for CaptureSubscriber {
            fn enabled(&self, metadata: &Metadata<'_>) -> bool {
                metadata.target() == "rasterkv"
            }
            fn new_span(&self, _span: &Attributes<'_>) -> Id {
                Id::from_u64(1)
            }
            fn record(&self, _span: &Id, _values: &Record<'_>) {}
            fn record_follows_from(&self, _span: &Id, _follows: &Id) {}
            fn event(&self, event: &Event<'_>) {
                let mut visitor = FieldVisitor::default();
                event.record(&mut visitor);
                self.0.lock().unwrap().push((
                    *event.metadata().level(),
                    event.metadata().target().to_string(),
                    visitor.0,
                ));
            }
            fn enter(&self, _span: &Id) {}
            fn exit(&self, _span: &Id) {}
        }

        let captured = Arc::new(Mutex::new(Vec::new()));
        let subscriber = CaptureSubscriber(captured.clone());
        tracing::subscriber::with_default(subscriber, || {
            let phase = "prepare";
            super::trace_warn!(code = 42u64, phase = %phase, "disk flush warning");
            super::trace_info!(bytes = 4096u64, "compaction info");
            super::trace_debug!(slot = 3u64, "epoch debug");
        });

        let events = captured.lock().unwrap();
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].0, Level::WARN);
        assert_eq!(events[0].1, "rasterkv");
        assert_eq!(events[0].2.get("code").map(String::as_str), Some("42"));
        assert_eq!(
            events[0].2.get("phase").map(String::as_str),
            Some("prepare")
        );
        assert_eq!(
            events[0].2.get("message").map(String::as_str),
            Some("disk flush warning")
        );

        assert_eq!(events[1].0, Level::INFO);
        assert_eq!(events[1].2.get("bytes").map(String::as_str), Some("4096"));

        assert_eq!(events[2].0, Level::DEBUG);
        assert_eq!(events[2].2.get("slot").map(String::as_str), Some("3"));
    }
}
