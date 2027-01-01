# Tandem Inbox

Tandem Inbox is the consumer side of
[Tandem](https://github.com/alirux/tandem-transactional-outbox-kafka). Tandem delivers each event at
least once: a restart, a rebalance or a republish can hand the same event to your consumer again.
Tandem Inbox turns that into an effect applied exactly once.

## An inbox that stores no messages

Most inboxes keep a table of the messages they have processed. Tandem Inbox keeps **one number per
aggregate**: the highest event id (`ce_id`) it has applied. The number is written in the same database
transaction as your handler's effect, so the two succeed or fail together.

- An event whose id is **above** the number is new: the number advances and your handler runs.
- An event whose id is **not above** it is a duplicate: your handler does not run, and the event is
  acknowledged as usual.

The state grows with the number of aggregates, not with the number of messages. A redelivery is
recognized however old it is, and reading a whole topic again is safe.

The price is one row per aggregate ever seen, which is never removed. It suits aggregates that receive
many events.

## What it needs from you

The number only means something if the ids of an aggregate grow and its events reach one consumer at a
time, in order. That is a short list of [prerequisites](prerequisites.md) on the producer and on the
consumer. Read them before you go live.

## What this guide covers

| Page | Question it answers |
|---|---|
| [Getting Started](getting-started.md) | What do I add to a plain Java Kafka consumer, in what order? |
| [Getting Started with Spring](getting-started-spring.md) | What do I add to a Spring Boot Kafka listener, as an annotation or as a call? |
| [Tandem and Tandem Inbox Together](with-tandem.md) | How do the producer and the consumer fit, on a runnable example, and what happens at each failure? |
| [On MySQL](mysql.md) | What do I install, set and watch when my effects are on MySQL? |
| [Prerequisites](prerequisites.md) | What must be true on the producer and on the consumer for the mark to be sound? |
| [The Handler Contract](handler-contract.md) | What may my handler do, and what stays my job? |
| [Errors and Poison Events](errors.md) | What happens when something fails, and what do I watch? |
| [Recovery and Operations](recovery.md) | Something went wrong: which runbook do I follow, and how do I skip, reset or delete marks? |
| [Observability](observability.md) | What do I put on the dashboard, what do I alert on, and how do I follow one event across services? |
| [Testing](testing.md) | How do I test a handler, an adapter or an envelope reader, and prove a handler survives redelivery? |
| [Troubleshooting](troubleshooting.md) | The consumer does not start, an event is applied twice or missing, a partition is stuck: what is the cause? |
| [Configuration Reference](configuration.md) | Which `tandem.inbox` properties exist on Spring Boot, and what are their defaults? |
| [Adopting with an Agent](adoption.md) | Can an agent add Tandem Inbox to my consumer, and what does it ask me and leave alone? |
| [Compatibility](compatibility.md) | Which Java, PostgreSQL, MySQL, Kafka, Spring Boot and Tandem versions, and what does 1.0.0 freeze? |
| [Performance](performance.md) | What does the mark cost per event, and how does its state grow? |

This covers plain Java and Spring Boot on Kafka, with PostgreSQL or, **Since 0.2**, MySQL 8.4 or 9.7, and the CloudEvents envelope Tandem
publishes. Quarkus and RabbitMQ come later and will get their own pages.

## Adding it to your build

Import the BOM and declare the modules without a version, so that every module of the release moves
together:

=== "Gradle"

    ```kotlin
    dependencies {
        implementation(platform("com.codingful:tandem-inbox-bom:0.1.0"))
        implementation("com.codingful:tandem-inbox-core")
    }
    ```

=== "Maven"

    ```xml
    <dependencyManagement>
        <dependencies>
            <dependency>
                <groupId>com.codingful</groupId>
                <artifactId>tandem-inbox-bom</artifactId>
                <version>0.1.0</version>
                <type>pom</type>
                <scope>import</scope>
            </dependency>
        </dependencies>
    </dependencyManagement>
    ```

The released versions are listed on
[Maven Central](https://central.sonatype.com/artifact/com.codingful/tandem-inbox-bom). To try one that is not
there, build the repository and publish it to your local Maven repository. The modules to declare are on each
getting started page, and what a version promises is in [Compatibility](compatibility.md).
