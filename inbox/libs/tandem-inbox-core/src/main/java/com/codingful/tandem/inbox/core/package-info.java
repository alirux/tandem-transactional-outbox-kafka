/**
 * The functional core of Tandem Inbox: deciding whether an event is applied or discarded, from the
 * high-water mark of its aggregate, and the ports the adapters implement.
 *
 * <p>An event is identified by {@code (ce_source, ce_id)} and belongs to the aggregate named by
 * {@code ce_subject}. See {@code docs/HLD.md}.
 */
package com.codingful.tandem.inbox.core;
