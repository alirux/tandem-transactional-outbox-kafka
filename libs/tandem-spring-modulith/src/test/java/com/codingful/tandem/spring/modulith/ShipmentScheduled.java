package com.codingful.tandem.spring.modulith;

import org.springframework.modulith.events.Externalized;

/** An event Spring Modulith externalizes with its defaults: the type's local name as target, no key. */
@Externalized
record ShipmentScheduled(String id) {
}
