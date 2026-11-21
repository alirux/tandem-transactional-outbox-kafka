/**
 * The OpenTelemetry adapter of Tandem Inbox: one consumer span per record, child of the trace context the
 * producer propagated. See {@code docs/LLD-observability.md} section 4.
 */
package com.codingful.tandem.inbox.tracing.otel;
