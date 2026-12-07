package com.codingful.tandem.spring.modulith;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Binds {@code tandem.modulith.*} (HLD-spring-modulith §5.2, §7).
 *
 * @param lockedWrite whether every row the recorder writes takes the transaction-scoped advisory lock on
 *                    its aggregate id before the insert (HLD-seq §4.2), serializing concurrent writers of
 *                    one key; off by default, because it turns them into waiters
 */
@ConfigurationProperties("tandem.modulith")
record TandemModulithProperties(@DefaultValue("false") boolean lockedWrite) {
}
