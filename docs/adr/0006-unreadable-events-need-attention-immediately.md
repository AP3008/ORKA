# Unreadable events need attention immediately

Bytes that can't be deserialized, or can't be converted to the handler's parameter type, fail the same way on every attempt. ORKA holds such an event and marks its key as needing attention without any automatic retry. Later events for that key wait behind it, because dropping it would lose an event and passing it would break the order.

## Consequences

- Spring raises deserialization errors before any listener runs, so the wrapped deserializer has to catch them, including those reported by Spring's `ErrorHandlingDeserializer`.
