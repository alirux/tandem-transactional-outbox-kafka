package com.codingful.tandem.spring.relay;

import com.codingful.tandem.core.OutboxRecord;
import com.codingful.tandem.core.TandemHeaders;
import com.codingful.tandem.core.port.TopicRouter;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The default routing of a relay that was not told to honour the destination a row names
 * (HLD-row-destination §4). It says so on the first such row, once: the event lands on a topic its writer
 * did not choose, and nothing else would show it.
 */
final class IgnoredDestinationRouter implements TopicRouter {

    private static final Logger LOG = LoggerFactory.getLogger(IgnoredDestinationRouter.class);

    private final TopicRouter router;
    private final AtomicBoolean warned = new AtomicBoolean();

    IgnoredDestinationRouter(TopicRouter router) {
        this.router = router;
    }

    @Override
    public String topicFor(OutboxRecord record) {
        String topic = router.topicFor(record);
        if (record.headers().containsKey(TandemHeaders.DESTINATION) && warned.compareAndSet(false, true)) {
            LOG.warn("Outbox row names its destination and the relay ignores it; to honour it set"
                    + " `tandem.kafka.topic-from-header=true` (logged once) rowId:{}, aggregateType:{},"
                    + " aggregateId:{}, topic:{}", record.id(), record.aggregateType(), record.aggregateId(), topic);
        }
        return topic;
    }
}
