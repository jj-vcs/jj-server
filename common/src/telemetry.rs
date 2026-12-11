// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! OpenTelemetry trace context over gRPC, so that one client action and the RPCs it makes
//! show as one trace.
//!
//! A client puts the W3C `traceparent` (and `tracestate`) of its current `tracing` span into
//! the request metadata with [`inject_current_context`]; a server takes it back with
//! [`extract_context`] and makes it the parent of the span it serves the RPC in. Both are
//! no-ops unless the process installed an OpenTelemetry layer in its `tracing` subscriber:
//! without one, the current span has no trace context, and nothing is sent.
//!
//! With the `otlp` feature, [`otlp_layer`] builds that layer, exporting spans over OTLP/HTTP
//! when `OTEL_EXPORTER_OTLP_ENDPOINT` or `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` is set, and
//! returns nothing otherwise. The exporter and the sampler read the standard `OTEL_*`
//! variables (endpoint, headers, timeout, `OTEL_TRACES_SAMPLER`); the default sampler,
//! `parentbased_always_on`, samples what the caller sampled and every call without one.
//!
//! The context is a hint for observability only: a caller can send any trace id, or mark its
//! trace not sampled to keep the server's spans of its calls out, and nothing may depend on
//! it for correctness or access control.

use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator as _};
use opentelemetry::trace::TraceContextExt as _;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use tonic::metadata::{MetadataKey, MetadataMap, MetadataValue};
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

/// Puts the trace context of the current `tracing` span into `metadata`, if it has one.
pub fn inject_current_context(metadata: &mut MetadataMap) {
    let context = tracing::Span::current().context();
    if !context.span().span_context().is_valid() {
        return;
    }
    TraceContextPropagator::new().inject_context(&context, &mut MetadataInjector(metadata));
}

/// The trace context that `headers` carry, if they carry a well-formed one.
pub fn extract_context(headers: &http::HeaderMap) -> Option<opentelemetry::Context> {
    let context = TraceContextPropagator::new().extract(&HeaderExtractor(headers));
    context.span().span_context().is_valid().then_some(context)
}

struct MetadataInjector<'a>(&'a mut MetadataMap);

impl Injector for MetadataInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        if let (Ok(key), Ok(value)) = (
            MetadataKey::from_bytes(key.as_bytes()),
            MetadataValue::try_from(value.as_str()),
        ) {
            self.0.insert(key, value);
        }
    }
}

struct HeaderExtractor<'a>(&'a http::HeaderMap);

impl Extractor for HeaderExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|value| value.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(http::HeaderName::as_str).collect()
    }
}

/// Flushes and stops the span exporter when dropped: keep it until the process exits.
#[cfg(feature = "otlp")]
pub struct TracerGuard(opentelemetry_sdk::trace::SdkTracerProvider);

#[cfg(feature = "otlp")]
impl Drop for TracerGuard {
    fn drop(&mut self) {
        if let Err(err) = self.0.shutdown() {
            tracing::warn!("OpenTelemetry: could not flush the last spans: {err}");
        }
    }
}

/// A `tracing` layer that exports spans to the OTLP collector.
#[cfg(feature = "otlp")]
pub type OtlpLayer<S> =
    tracing_opentelemetry::OpenTelemetryLayer<S, opentelemetry_sdk::trace::Tracer>;

/// A `tracing` layer that exports spans as `service_name` over OTLP/HTTP, and the guard that
/// flushes them at exit; `None` unless an OTLP endpoint is configured (see the module doc).
#[cfg(feature = "otlp")]
pub fn otlp_layer<S>(
    service_name: &'static str,
) -> Result<Option<(OtlpLayer<S>, TracerGuard)>, opentelemetry_otlp::ExporterBuildError>
where
    S: tracing::Subscriber + for<'span> tracing_subscriber::registry::LookupSpan<'span>,
{
    use opentelemetry::trace::TracerProvider as _;

    let configured = [
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
    ]
    .iter()
    .any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()));
    if !configured {
        return Ok(None);
    }
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .build()?;
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_resource(
            opentelemetry_sdk::Resource::builder()
                .with_service_name(service_name)
                .build(),
        )
        .build();
    let layer = tracing_opentelemetry::layer().with_tracer(provider.tracer(service_name));
    Ok(Some((layer, TracerGuard(provider))))
}

#[cfg(test)]
mod tests {
    use opentelemetry::trace::{SpanContext, TraceFlags, TraceState, TracerProvider as _};
    use tracing_subscriber::layer::SubscriberExt as _;

    use super::*;

    #[test]
    fn nothing_is_sent_without_an_opentelemetry_layer() {
        let mut metadata = MetadataMap::new();
        tracing::info_span!("rpc").in_scope(|| inject_current_context(&mut metadata));
        assert!(metadata.is_empty(), "{metadata:?}");
    }

    #[test]
    fn the_context_survives_a_round_trip() {
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("client");
            let sent = span.context().span().span_context().clone();
            assert!(sent.is_valid());
            let mut metadata = MetadataMap::new();
            span.in_scope(|| inject_current_context(&mut metadata));
            let traceparent = metadata.get("traceparent").expect("a traceparent");
            assert!(traceparent
                .to_str()
                .unwrap()
                .contains(&sent.trace_id().to_string()));

            let received = extract_context(&metadata.into_headers()).expect("a context");
            let received = received.span().span_context().clone();
            assert_eq!(received.trace_id(), sent.trace_id());
            assert_eq!(received.span_id(), sent.span_id());
            assert!(received.is_remote());
        });
    }

    #[test]
    fn a_malformed_traceparent_is_no_context() {
        let mut headers = http::HeaderMap::new();
        headers.insert("traceparent", "00-not-a-trace-01".parse().unwrap());
        assert!(extract_context(&headers).is_none());
        assert!(extract_context(&http::HeaderMap::new()).is_none());
        // A valid one, for contrast.
        let valid = SpanContext::new(
            opentelemetry::trace::TraceId::from_hex("4bf92f3577b34da6a3ce929d0e0e4736").unwrap(),
            opentelemetry::trace::SpanId::from_hex("00f067aa0ba902b7").unwrap(),
            TraceFlags::SAMPLED,
            true,
            TraceState::default(),
        );
        headers.insert(
            "traceparent",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
                .parse()
                .unwrap(),
        );
        assert_eq!(
            extract_context(&headers).unwrap().span().span_context(),
            &valid
        );
    }

    /// The environment is process-wide: this is the only test of the crate that reads or
    /// writes these variables.
    #[cfg(feature = "otlp")]
    #[test]
    fn otlp_layer_needs_an_endpoint() {
        type Registry = tracing_subscriber::Registry;
        const VARS: [&str; 2] = [
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
        ];
        let clear = || VARS.iter().for_each(|name| std::env::remove_var(name));
        clear();
        assert!(otlp_layer::<Registry>("test").unwrap().is_none());
        std::env::set_var(VARS[0], "");
        assert!(otlp_layer::<Registry>("test").unwrap().is_none(), "empty");
        for name in VARS {
            clear();
            std::env::set_var(name, "http://127.0.0.1:1");
            assert!(otlp_layer::<Registry>("test").unwrap().is_some(), "{name}");
        }
        clear();
    }
}
