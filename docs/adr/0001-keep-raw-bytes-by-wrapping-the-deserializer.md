# Keep the raw bytes by wrapping the deserializer

A held event must be retried exactly as it arrived, so ORKA wraps the key and value deserializers of its own listeners and keeps the raw key, raw value and headers next to the record. Headers are copied before the real deserializer runs, because Spring's JSON deserializer deletes the type headers it reads.

## Considered Options

- Re-reading the event from Kafka: fails once the topic's retention expires.
- Serializing the object again: may not give the same bytes.

## Consequences

- The wrapping happens in the consumer factory and only for ORKA listeners. Other listeners that share the factory must not be affected.
- ORKA works on a copy of the consumer factory. Only `DefaultKafkaConsumerFactory` itself can be copied, so any other class is refused, including its subclasses, whose overrides would be lost.
- The raw parts travel from the deserializers to the listener as an extra header. ORKA removes it before the handler runs, but the application's `RecordInterceptor` and Kafka's `ConsumerInterceptor` can see it. An interceptor that returns another record must keep the headers. Without the raw parts ORKA can't hold the event, so it never runs the event and the partition stops.
- A retry rebuilds the record from the raw parts, with deserializers created the way Kafka creates the listener's own, one set per worker. If the application gave Spring one deserializer instance, the workers share it with the consumers, because ORKA can't copy it. That instance must be safe to use from several threads, even with a `concurrency` of 1.
- The timestamp type and the leader epoch are not kept. A retried record always says `CREATE_TIME` and has no leader epoch. A handler can notice on a topic with `message.timestamp.type=LogAppendTime`, or if it reads `leaderEpoch()`.
- `RawBytesTest` shows this working on Spring Kafka 4.2.1 with `RECORD` and `BATCH`, both consumer group protocols, and with and without `ErrorHandlingDeserializer`.
