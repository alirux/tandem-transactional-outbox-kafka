package com.codingful.tandem.spring.modulith;

import org.springframework.modulith.events.Externalized;

/** An event Spring Modulith externalizes with a target and a key expression. */
@Externalized("orders::#{id()}")
record OrderCompleted(String id) {
}
