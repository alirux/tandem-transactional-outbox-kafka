package org.springframework.modulith.events.namastack;

import org.springframework.context.ApplicationListener;
import org.springframework.context.PayloadApplicationEvent;

/**
 * Stands in for the recorder of another outbox provider for Spring Modulith, under the class name the real
 * one has, so Tandem's refusal to share the outbox mode can be shown without that provider's library.
 */
public class NamastackOutboxEventRecorder implements ApplicationListener<PayloadApplicationEvent<?>> {

    @Override
    public void onApplicationEvent(PayloadApplicationEvent<?> event) {
    }
}
