package org.springframework.modulith.events.jobrunr;

import org.springframework.context.event.EventListener;

/**
 * Stands in for the recorder of another outbox provider for Spring Modulith, under the class name the real
 * one has, listening through an annotated method rather than as an application listener: Tandem's refusal to
 * share the outbox mode must not depend on how the other provider listens.
 */
public class JobRunrEventExternalizer {

    @EventListener
    public void on(Object event) {
    }
}
