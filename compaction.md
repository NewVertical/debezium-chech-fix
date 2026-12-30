# **Confluent Kafka Log Compaction: Architecture, Java Implementation, and Practical Use Cases**

Senior Solutions Architect | Technical Architecture and Implementation Guide

## **1. Understanding Kafka Log Compaction**

When designing enterprise event-driven systems using Confluent Kafka, one of the more important decisions we need to make is how long information should remain available within a Kafka topic and, more importantly, what information needs to be retained.

Kafka is fundamentally a distributed, append-only log. When producers publish messages, those messages are appended to partitions and assigned offsets. Consumers can then read those messages independently, maintaining their own position within the log.

However, there are situations where retaining every historical event is unnecessary. Instead, we may only be interested in the most recent value associated with a particular key.

This is where **Kafka log compaction** becomes useful.

Log compaction is a Kafka storage-management mechanism that allows us to retain the latest record for each message key while eventually removing older records associated with that same key.

Consider a simple example involving customer information.

A customer is created, their address changes, their phone number changes, and eventually their account status changes. Each of these operations could generate a new event in Kafka.

With traditional time-based retention, the records are retained until the configured retention period expires. With log compaction, Kafka can eventually eliminate superseded records while preserving the most recent state for each key.

**The important distinction is that log compaction is not simply another form of retention. It changes the way we can use Kafka to represent and reconstruct application state.**

### **A simple example**

Assume we have a topic named `customer-profile` containing the following records:

| Offset | Key      | Value                        |
| ------ | -------- | ---------------------------- |
| 0      | CUST-100 | Name: John, City: Baltimore  |
| 1      | CUST-200 | Name: Sarah, City: Annapolis |
| 2      | CUST-100 | Name: John, City: Easton     |
| 3      | CUST-300 | Name: Mike, City: Cambridge  |
| 4      | CUST-200 | Name: Sarah, City: Salisbury |
| 5      | CUST-100 | Name: John, City: Ocean City |

Notice that `CUST-100` appears three times, and `CUST-200` appears twice.

These messages represent updates to the same logical entities.

Before log compaction

Background log cleaner runs

After eligible records are compacted

Conceptual illustration of a fully compacted log. Actual compaction is asynchronous, so older records may remain until they become eligible and the cleaner processes them.

After compaction, the logical state is:

```
CUST-300 → Mike, Cambridge
CUST-200 → Sarah, Salisbury
CUST-100 → John, Ocean City
```

Notice that the surviving records retain their original offsets. Kafka does not renumber the log after compaction, and gaps in offsets are perfectly normal.

This capability becomes particularly important when building applications that need to recover their current state without relying on an external database.

## **2. How compaction actually works internally**

To understand how compaction works, we need to look at the relationship between Kafka partitions, log segments, and the background log cleaner.

Each Kafka partition is composed of log segments. Messages are written sequentially into the active segment, and Kafka periodically rolls the active segment based on segment size or time.

Kafka's log cleaner operates on eligible, inactive segments, identifying records that have been superseded by newer records with the same key.

The cleaner uses a map of keys to their latest offsets within the range it processes. It then rewrites eligible segments, excluding superseded records.

### **Important architectural characteristics**

- **Compaction is asynchronous.** A newer record does not immediately remove the older record.
- **Compaction operates independently for each partition.** Records with the same key must be routed to the same partition for meaningful per-key compaction.
- **Ordering is preserved among surviving records.** Their original offsets remain intact.
- **Compaction is not a deduplication guarantee.** Multiple records for the same key may coexist while the cleaner has not yet processed them.
- **The latest value is retained, subject to retention and tombstone semantics.** The latest value is not necessarily the last value physically visible during every read.
- **Compaction does not change the producer or consumer API.** Applications continue using ordinary Kafka producers and consumers.

A critical point is that Kafka compaction is based on the **serialized message key**, not a field in the message value.

For example, publishing the following JSON does not automatically make `customerId` the Kafka key:

```
{
  "customerId": "CUST-100",
  "name": "John",
  "city": "Easton"
}
```

The producer must explicitly set `CUST-100` as the record key.

This is particularly important when integrating with systems such as MuleSoft, Pega, Debezium, and other enterprise applications where the business identifier may exist within the message payload but is not necessarily assigned as the Kafka record key.

## **3. Configuring Kafka topics for compaction**

Kafka supports three primary cleanup-policy configurations.

| Cleanup policy   | Behavior                                                                 | Typical application                              |
| ---------------- | ------------------------------------------------------------------------ | ------------------------------------------------ |
| `delete`         | Removes older log segments based on time or size                         | Transactional events, audit events               |
| `compact`        | Retains the latest state per key through background compaction           | Customer profiles, configuration, reference data |
| `compact,delete` | Compacts records but also removes segments according to retention limits | Bounded historical state, regenerable caches     |

For enterprise applications where we want to maintain the latest state indefinitely, `compact` is generally the appropriate choice.

We need to be careful with `compact,delete`. Combining the policies means that Kafka can remove even the latest record for a key when its containing segment becomes eligible for deletion. Therefore, it should not be used when Kafka is expected to maintain a complete, indefinitely recoverable state.

### **Creating a compacted topic**

Using the Confluent Kafka CLI tools, we can create a topic configured for compaction.

```
kafka-topics \
  --bootstrap-server kafka-broker:9092 \
  --create \
  --topic customer-profile \
  --partitions 6 \
  --replication-factor 3 \
  --config cleanup.policy=compact \
  --config min.cleanable.dirty.ratio=0.5 \
  --config min.compaction.lag.ms=60000 \
  --config delete.retention.ms=86400000
```

In this example, we have created a six-partition topic with three replicas.

The important configurations are:

| Configuration               | Example    | Purpose                                                         |
| --------------------------- | ---------- | --------------------------------------------------------------- |
| `cleanup.policy`            | `compact`  | Enables log compaction                                          |
| `min.cleanable.dirty.ratio` | `0.5`      | Dirty-log ratio used to determine cleaning eligibility          |
| `min.compaction.lag.ms`     | `60000`    | Keeps records ineligible for compaction for at least 60 seconds |
| `max.compaction.lag.ms`     | `3600000`  | Makes older records eligible even when the dirty ratio is low   |
| `delete.retention.ms`       | `86400000` | Tombstone retention interval, 24 hours                          |
| `segment.ms`                | `3600000`  | Example time-based segment-roll threshold                       |

These are example values rather than universal production recommendations. In particular, `max.compaction.lag.ms` influences eligibility, not a guaranteed completion deadline. The actual cleaner must have sufficient capacity to process the eligible segments.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.confluent.io\&sz=32)

Confluent Documentation+1



### **Updating an existing topic**

```
kafka-configs \
  --bootstrap-server kafka-broker:9092 \
  --entity-type topics \
  --entity-name customer-profile \
  --alter \
  --add-config cleanup.policy=compact
```

We can verify the configuration:

```
kafka-configs \
  --bootstrap-server kafka-broker:9092 \
  --entity-type topics \
  --entity-name customer-profile \
  --describe
```

These examples assume the command-line environment has already been configured for the cluster's security requirements. In an enterprise Confluent deployment using mTLS, SASL, or other authentication mechanisms, the appropriate client configuration must also be supplied.

## **4. Implementing compaction with the Kafka Java libraries**

An important concept is that **the Java producer does not perform compaction**.

Compaction is handled by the Kafka brokers. The Java libraries are responsible for publishing records with correctly defined keys, consuming those records, and reconstructing the resulting state.

For a basic implementation, we will use the Apache Kafka Java client distributed through the `org.apache.kafka:kafka-clients` dependency.

### **4.1 Maven dependency**

```
<dependency>
    <groupId>org.apache.kafka</groupId>
    <artifactId>kafka-clients</artifactId>
    <version>${kafka.clients.version}</version>
</dependency>
```

The version should be selected based on the Kafka client version approved for the environment and verified against the broker compatibility requirements.

### **4.2 Creating a Java producer**

The following example publishes customer-profile snapshots. Notice that we are always assigning the customer ID as the Kafka message key.

```

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class CustomerProducer {

    public static void main(String[] args) throws Exception {

        Properties props = new Properties();

        props.put(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
            "kafka-broker:9092"
        );

        props.put(
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName()
        );

        props.put(
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
            StringSerializer.class.getName()
        );

        props.put(
            ProducerConfig.ACKS_CONFIG,
            "all"
        );

        props.put(
            ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,
            "true"
        );

        try (KafkaProducer<String, String> producer =
                 new KafkaProducer<>(props)) {

            publish(producer, "CUST-100",
                "{\"name\":\"John\",\"city\":\"Baltimore\"}");

            publish(producer, "CUST-200",
                "{\"name\":\"Sarah\",\"city\":\"Annapolis\"}");

            publish(producer, "CUST-100",
                "{\"name\":\"John\",\"city\":\"Easton\"}");

            publish(producer, "CUST-100",
                "{\"name\":\"John\",\"city\":\"Ocean City\"}");

            publish(producer, "CUST-200",
                "{\"name\":\"Sarah\",\"city\":\"Salisbury\"}");
        }
    }

    private static void publish(
        KafkaProducer<String, String> producer,
        String key,
        String value
    ) throws Exception {

        ProducerRecord<String, String> record =
            new ProducerRecord<>(
                "customer-profile",
                key,
                value
            );

        RecordMetadata metadata =
            producer.send(record).get();

        System.out.printf(
            "Key=%s Partition=%d Offset=%d%n",
            key,
            metadata.partition(),
            metadata.offset()
        );
    }
}

```

Assuming the topic is initially empty and all five records are assigned to the same partition, the output would look something like:

```
Key=CUST-100 Partition=2 Offset=0
Key=CUST-200 Partition=2 Offset=1
Key=CUST-100 Partition=2 Offset=2
Key=CUST-100 Partition=2 Offset=3
Key=CUST-200 Partition=2 Offset=4
```

The actual partition assignments will depend on the producer partitioner and serialized keys. Offsets are maintained independently for each partition.

### **Why the key is so important**

If we publish all five messages with a null key, Kafka has no way to determine that two records belong to the same customer.

Even if the JSON contains the same customer ID, Kafka does not inspect the payload to identify logical entities.

This is one of the more common mistakes made when developers begin working with compacted topics.

I would establish a standard that **every compacted business-state topic must have a documented, stable key schema**.

For example:

```
Topic: customer-profile
Key: customerId
Value: Complete Customer Profile
```

The producer should publish the complete current state of the entity rather than only the individual field that changed.

If a message contains only:

```
{
  "city": "Ocean City"
}
```

compaction may eventually eliminate the earlier record containing the customer's name, address, and other information.

A consumer rebuilding state from the compacted log would no longer have enough information to reconstruct the complete customer profile.

This distinction between complete snapshots and partial update events is fundamental to designing compacted topics correctly.

## **5. Consuming compacted topics and rebuilding application state**

One of the most useful capabilities of log compaction is that an application can reconstruct its state simply by consuming the records retained in a compacted topic.

Consider a service that needs a local cache of customer information.

Rather than querying a central database every time it needs customer details, the service can read the compacted topic and build its own in-memory representation.

Each consumer application can maintain its own materialized view without requiring the producer to expose a synchronous query API.

### **Java consumer example**

```

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

public class CustomerStateConsumer {

    public static void main(String[] args) {

        Properties props = new Properties();

        props.put(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
            "kafka-broker:9092"
        );

        props.put(
            ConsumerConfig.GROUP_ID_CONFIG,
            "customer-state-service"
        );

        props.put(
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class.getName()
        );

        props.put(
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
            StringDeserializer.class.getName()
        );

        props.put(
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
            "earliest"
        );

        Map<String, String> customerState = new HashMap<>();

        try (KafkaConsumer<String, String> consumer =
                 new KafkaConsumer<>(props)) {

            consumer.subscribe(
                java.util.List.of("customer-profile")
            );

            while (true) {

                ConsumerRecords<String, String> records =
                    consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> record : records) {

                    if (record.value() == null) {
                        customerState.remove(record.key());
                    } else {
                        customerState.put(
                            record.key(),
                            record.value()
                        );
                    }

                    System.out.printf(
                        "Key=%s State=%s%n",
                        record.key(),
                        record.value()
                    );
                }
            }
        }
    }
}

```

This example demonstrates the state-update operation, but a production implementation needs additional handling for initial replay completion, partition rebalancing, offset management, and persistence.

Also, `auto.offset.reset=earliest` only applies when there is no valid committed offset for the consumer group. It does not automatically force a complete replay every time the application starts.

### **Expected logical state**

After the application consumes all five published records, the resulting map contains:

```
{
  "CUST-100": {
    "name": "John",
    "city": "Ocean City"
  },
  "CUST-200": {
    "name": "Sarah",
    "city": "Salisbury"
  }
}
```

This is the materialized state, not necessarily the exact sequence of messages the consumer received.

If the consumer reads the topic before compaction, it may see all five records. If it reads the topic after compaction has completed, it may see only the two surviving records.

Either way, assuming all relevant records are processed correctly, the final state is the same.

This is the primary architectural benefit: applications can recover the current state of an entity without requiring the entire historical event stream.

## **6. Deleting records using tombstones**

Compaction also provides a mechanism for removing entities from the logical state represented by a topic.

Kafka calls these records **tombstones**.

A tombstone is a record that contains a valid key but a null value.

For example, assume customer `CUST-100` has been deleted from the source system.

We can publish a tombstone using the Java producer:

```
ProducerRecord<String, String> tombstone =
    new ProducerRecord<>(
        "customer-profile",
        "CUST-100",
        null
    );

producer.send(tombstone).get();
```

Notice that the value is Java `null`, not the string `"null"` or an empty JSON object.

### **Expected behavior**

Before the tombstone is published:

```
Offset  Key        Value
0       CUST-100   John, Baltimore
1       CUST-200   Sarah, Annapolis
2       CUST-100   John, Ocean City
```

After publishing the tombstone:

```
Offset  Key        Value
0       CUST-100   John, Baltimore
1       CUST-200   Sarah, Annapolis
2       CUST-100   John, Ocean City
3       CUST-100   null
```

Once the records have been processed by compaction and the tombstone has completed its retention lifecycle, the logical state becomes:

```
CUST-200 → Sarah, Annapolis
```

The older `CUST-100` records are removed by compaction, and the tombstone itself can eventually be removed.

There is an important operational consideration here. If we have consumers that are significantly behind or applications that require considerable time to rebuild their state, we need to ensure that `delete.retention.ms` provides enough time for those consumers to observe tombstones.

Otherwise, a consumer performing a slow historical replay could miss a deletion marker.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.confluent.io\&sz=32)

Confluent Documentation+1



## **7. Using Kafka Streams with compacted topics**

So far, we have used the standard Java producer and consumer APIs.

However, Kafka Streams provides a more sophisticated mechanism for maintaining application state.

Kafka Streams is particularly useful when we need to build stateful applications that maintain local state stores, recover after failures, and process updates continuously.

One of its core abstractions is the `KTable`.

A `KStream` represents a stream of records. A `KTable` represents a continuously updated table, where each key corresponds to its latest observed value.

For a compacted topic containing complete entity snapshots, a `KTable` is often the natural abstraction.

### **Example: Materializing customer state**

```

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.*;

import java.util.Properties;

public class CustomerTableApplication {

    public static void main(String[] args) {

        Properties props = new Properties();

        props.put(
            StreamsConfig.APPLICATION_ID_CONFIG,
            "customer-table-service"
        );

        props.put(
            StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,
            "kafka-broker:9092"
        );

        props.put(
            StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,
            Serdes.StringSerde.class.getName()
        );

        props.put(
            StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,
            Serdes.StringSerde.class.getName()
        );

        StreamsBuilder builder = new StreamsBuilder();

        KTable<String, String> customers =
            builder.table(
                "customer-profile",
                Materialized.<String, String,
                    KeyValueStore<org.apache.kafka.common.utils.Bytes, byte[]>>
                    as("customer-state-store")
                    .withKeySerde(Serdes.String())
                    .withValueSerde(Serdes.String())
            );

        customers.toStream().foreach(
            (key, value) ->
                System.out.printf(
                    "Customer=%s Value=%s%n",
                    key,
                    value
                )
        );

        KafkaStreams streams =
            new KafkaStreams(builder.build(), props);

        Runtime.getRuntime().addShutdownHook(
            new Thread(streams::close)
        );

        streams.start();
    }
}

```

This example uses the Kafka Streams DSL to build a materialized state store.

Kafka Streams manages the local store and its recovery infrastructure, including changelog topics where appropriate. It also handles partition assignment and restoration as part of the application lifecycle.

The output reflects updates processed by the table, rather than only the final compacted result:

```
Customer=CUST-100 Value={"name":"John","city":"Baltimore"}
Customer=CUST-200 Value={"name":"Sarah","city":"Annapolis"}
Customer=CUST-100 Value={"name":"John","city":"Ocean City"}
```

A materialized store can subsequently be queried using the Kafka Streams state-store APIs. For example, once the application is running and the store is ready:

```
ReadOnlyKeyValueStore<String, String> store =
    streams.store(
        StoreQueryParameters.fromNameAndType(
            "customer-state-store",
            QueryableStoreTypes.keyValueStore()
        )
    );

String customer = store.get("CUST-100");

System.out.println(customer);
```

Expected output:

```
{"name":"John","city":"Ocean City"}
```

The query is local to the Kafka Streams instance. In a distributed deployment, the partition containing a particular key may be assigned to another instance, so an enterprise query API may need routing based on Kafka Streams metadata.

### **When I would use Kafka Streams**

I would generally use Kafka Streams when the application needs more than simply reading messages and forwarding them elsewhere.

Examples include maintaining reference-data caches, correlating records across topics, performing stateful aggregations, or providing continuously updated materialized views.

For applications that only need to publish or consume individual records, the standard Java Kafka client is often sufficient.

## **8. Enterprise use cases**

The value of compaction becomes more apparent when we consider the types of applications that are commonly integrated through Confluent Kafka.

| Use case                  | Suggested topic         | Key                             | Value                        |
| ------------------------- | ----------------------- | ------------------------------- | ---------------------------- |
| Customer master data      | `customer-state`        | Customer ID                     | Complete customer profile    |
| Employee directory        | `employee-state`        | Employee ID                     | Current employee information |
| Application configuration | `application-config`    | Application + configuration key | Current configuration        |
| Inventory availability    | `inventory-state`       | Warehouse + SKU                 | Current quantity and status  |
| Account balances          | `account-balance-state` | Account ID                      | Current calculated balance   |
| Device management         | `device-state`          | Device ID                       | Current device status        |
| Schema/reference metadata | `reference-data`        | Reference ID                    | Current definition           |

### **Use case A: Enterprise master-data distribution**

Suppose we have an Oracle database containing customer records and several downstream applications that need access to the current customer information.

Rather than requiring every application to connect directly to Oracle, we could use a CDC integration to publish changes to Kafka.

This architecture allows multiple applications to independently maintain the current state of customer records.

One consideration is that CDC tools may publish change envelopes rather than complete entity snapshots. We must account for the connector's message format and, where necessary, transform the CDC stream into a separate state-oriented topic.

I would typically separate the raw CDC events from the compacted state topic, particularly when the raw events are needed for troubleshooting, audit, or downstream event processing.

### **Use case B: Application configuration distribution**

Consider a group of applications running across multiple OpenShift clusters.

Each application requires a common set of configuration values that may change over time.

We could publish configuration records using keys such as:

```
application-a:database.timeout
application-a:retry.count
application-b:feature.enabled
```

A Java application could consume the compacted topic and maintain a local configuration cache.

This allows us to distribute configuration changes without requiring every application to continuously query a centralized configuration database.

We would still need to design for authorization, validation, sensitive-value handling, and configuration versioning.

### **Use case C: Device-state management**

Suppose we are collecting status information from several thousand devices.

Each device periodically reports its current state:

```
{
  "deviceId": "DEVICE-1024",
  "status": "ONLINE",
  "firmware": "2.4.1",
  "lastSeen": "2026-11-23T15:00:00Z"
}
```

We could retain the latest state for each device in a compacted topic.

However, there is an important difference between maintaining device state and collecting device telemetry.

A compacted topic is appropriate for the current device status. It is generally not appropriate for storing every temperature reading, performance measurement, or diagnostic event when historical analysis is required.

For those requirements, I would create separate topics.

```
device-telemetry-events   cleanup.policy=delete
device-current-state      cleanup.policy=compact
```

This separation provides both historical visibility and efficient current-state reconstruction.

## **9. Architectural considerations and common mistakes**

There are several areas I would specifically review before approving a compacted-topic design for production.

| Area               | Architectural recommendation                                                                          |
| ------------------ | ----------------------------------------------------------------------------------------------------- |
| Message keys       | Define stable business keys and enforce consistent serialization                                      |
| Partitioning       | Ensure all records for a logical entity use the same partitioning strategy                            |
| Message values     | Publish complete snapshots for state-reconstruction topics                                            |
| Ordering           | Use a consistent partitioning strategy and account for out-of-order updates from source systems       |
| Tombstones         | Establish deletion semantics and sufficient tombstone retention                                       |
| Consumer recovery  | Design replay, state restoration, and offset-management procedures                                    |
| Security           | Apply appropriate Confluent role bindings and client authentication                                   |
| Monitoring         | Track compaction delays, cleaner performance, storage utilization, and consumer lag                   |
| Schema evolution   | Use Schema Registry and compatible schemas for long-lived state topics                                |
| Audit requirements | Maintain separate immutable or appropriately retained event streams when complete history is required |

### **Compaction does not guarantee business-level correctness**

This is an important distinction.

Kafka retains the latest record by log position for a given key. It does not determine whether the record represents the most recent business transaction.

For example, suppose two systems publish customer updates:

```
Offset 100 → Customer version 12
Offset 101 → Customer version 11
```

From Kafka's perspective, offset 101 is newer.

If the topic is compacted, version 11 could become the surviving record even though version 12 represents the more recent business state.

Therefore, applications that integrate updates from multiple systems may require additional version validation, sequencing, or conflict-resolution logic before publishing the authoritative state.

### **Compaction and exactly-once processing**

Log compaction does not provide exactly-once processing guarantees.

Idempotent producers, Kafka transactions, consumer offset management, and Kafka Streams processing guarantees address different problems.

We should not assume that enabling compaction eliminates duplicate business events or prevents duplicate side effects.

### **Compaction and data recovery**

Compacted topics can be an effective recovery mechanism for application state, but they are not a complete replacement for backups.

For example, if an application accidentally publishes incorrect values for every customer, compaction may eventually remove the previous correct values.

Similarly, an accidental tombstone can cause the prior state to be eliminated.

For critical enterprise data, I would maintain independent recovery mechanisms, such as source-system backups, immutable historical events, or other appropriate recovery stores.

## **10. Compaction versus event sourcing**

One of the more useful ways to think about compaction is to distinguish between an event stream and a state stream.

An event stream tells us **what happened**.

A compacted state stream tells us **what the current state is**.

Consider a bank account.

An event stream might contain:

```
Account Created       +1000
Deposit                +500
Withdrawal             -200
Deposit                +300
```

The current balance is:

```
Account 1001 → Balance: 1600
```

If we compacted the original transaction events using the account ID as the key, we would eventually lose the earlier transactions.

That would be unacceptable for an accounting or financial system.

Instead, we should use two topics:

```
account-transactions
    cleanup.policy=delete
    retention based on business requirements

account-current-balance
    cleanup.policy=compact
```

A stream-processing application could consume the transactions and publish the current balance into the compacted topic.

This pattern is closely related to CQRS, where we separate the representation of business changes from the representation used to query current state.

It is also important to recognize that `cleanup.policy=delete` does not automatically provide permanent event retention. Financial and regulated systems need explicit retention, archival, and recovery policies.

## **11. Production recommendations for Confluent Kafka on OpenShift**

For an enterprise Confluent deployment running on OpenShift, I would establish a few additional operational standards.

First, compacted topics should be treated as a distinct class of topic within the organization's Kafka governance model.

Their configurations, expected key schemas, retention requirements, and recovery expectations should be documented.

Second, we need to monitor the log cleaner.

Compaction consumes broker CPU, disk I/O, and memory resources. Large compacted topics with high update frequencies can create significant background processing workloads.

We should monitor metrics such as compaction delay, cleaner throughput, and the number of partitions waiting for cleaning.

Third, we need to consider the relationship between Kafka topic partitions and the applications consuming them.

A stateful application may distribute its local state across multiple instances based on partition ownership. Rebalancing, application restarts, and disaster recovery all affect the time required to restore that state.

Finally, where applications use mTLS and Confluent role-based access control, I would continue using the existing principal and role-binding model rather than introducing topic-specific ACLs.

For example, a producer should have the appropriate permissions to write to the compacted topic, while a consuming application should have the permissions required to read the topic and participate in its consumer group.

Kafka Streams applications may require additional permissions for internal topics and their lifecycle management.

## **12. How I would decide whether to use compaction**

The following decision guide summarizes when compaction is appropriate.

**Topic cleanup policy advisor**

Step 1 of 3

Do consumers need every historical event?

YesNo

## **13. Final architectural perspective**

When we introduce log compaction into a Confluent Kafka architecture, we are doing more than optimizing disk usage.

We are establishing a mechanism for representing application state within a distributed event-streaming platform.

That distinction affects how we design message schemas, assign keys, partition topics, recover applications, and integrate downstream systems.

For most enterprise environments, I would favor a design where historical business events and current business state are represented separately.

This provides the flexibility to support real-time event processing while also allowing applications to efficiently reconstruct their current state.

The important thing is to design the topic around its intended purpose rather than simply enabling compaction because it reduces the number of retained records.

## **Learn more**

The following references provide additional implementation and architectural details:

- [Confluent Kafka Log Compaction — Official Documentation](https://docs.confluent.io/kafka/design/log_compaction.html?utm_source=chatgpt.com)
- [Confluent Developer — Topic Compaction Course](https://developer.confluent.io/courses/architecture/compaction/?utm_source=chatgpt.com)
- [Confluent Kafka Java Client Documentation](https://docs.confluent.io/kafka-clients/java/current/index.html?utm_source=chatgpt.com)
- [Apache Kafka Streams Documentation](https://kafka.apache.org/documentation/?utm_source=chatgpt.com#streams)
- [Apache Kafka Configuration Reference](https://kafka.apache.org/documentation/?utm_source=chatgpt.com#configuration)

