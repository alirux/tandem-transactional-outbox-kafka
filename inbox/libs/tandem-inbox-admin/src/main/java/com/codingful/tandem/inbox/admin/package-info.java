/**
 * The REST Admin API of Tandem Inbox (HLD-admin, LLD-admin §2): the operations on the marks of
 * {@link com.codingful.tandem.inbox.core.port.InboxAdmin} over HTTP, on Spring MVC, as the OpenAPI contract
 * {@code docs/admin-api.openapi.yaml} states them. Off by default: served only when
 * {@code tandem.inbox.admin.enabled} is {@code true}. The host secures it.
 *
 * <p>The one public type is the autoconfiguration; everything under {@code internal} may change in any
 * release.
 */
package com.codingful.tandem.inbox.admin;
