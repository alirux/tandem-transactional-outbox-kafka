/**
 * The Kafka adapter of Tandem Inbox: reads the CloudEvents records Tandem publishes and commits the
 * offset only after the transaction that applied them.
 */
package com.codingful.tandem.inbox.kafka;
