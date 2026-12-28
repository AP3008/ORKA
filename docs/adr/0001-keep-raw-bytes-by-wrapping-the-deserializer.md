# Keep the raw bytes by wrapping the deserializer

A held event must be retried exactly as it arrived, so ORKA wraps the key and value deserializers of its own listeners and keeps the raw key, raw value and headers next to the record. Headers are copied before the real deserializer runs, because Spring's JSON deserializer deletes the type headers it reads.

## Considered Options

- Re-reading the event from Kafka: fails once the topic's retention expires.
- Serializing the object again: may not give the same bytes.

## Consequences

- The wrapping happens in the consumer factory and only for ORKA listeners. Other listeners that share the factory must not be affected.
- A throwaway test on Spring Kafka 4.2.1 showed this working with `RECORD` and `BATCH`, both consumer group protocols, and with and without `ErrorHandlingDeserializer`.
