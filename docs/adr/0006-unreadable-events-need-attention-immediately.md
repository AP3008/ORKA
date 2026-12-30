# Unreadable events need attention immediately

Bytes that can't be deserialized, or can't be converted to the handler's parameter type, fail the same way on every attempt. ORKA holds such an event and marks its key as needing attention without any automatic retry. Later events for that key wait behind it, because dropping it would lose an event and passing it would break the order.

## Consequences

- Spring raises deserialization errors before any listener runs, so the wrapped deserializer has to catch them, including those reported by Spring's `ErrorHandlingDeserializer`.
- A required header that is missing or has the wrong type counts too, because the event will never get another one.
- A handler can throw the same exception types as Spring, and Spring wraps both the same way. So ORKA reads the stack trace of the exception. It must show that, inside ORKA's own call, Spring was still in `MessagingMessageListenerAdapter.toMessagingMessage` or `InvocableHandlerMethod.getMethodArgumentValues`, and that `InvocableHandlerMethod` had not called anything else before that.
- Without that proof, the failure is an ordinary one and is retried. A retry too many is harmless, while a wrong "needs attention" stops a customer until an operator comes. That is what happens if Spring renames any of these methods, or if the JVM runs with `-XX:-StackTraceInThrowable`. `ConversionFailureTest` fails if a new version of Spring does.
- ORKA can't tell broken bytes from a deserializer that fails for a passing reason, for example because its schema registry is down. Every key that gets an event during such an outage needs attention. To recover, an operator retries all keys once the outage is over.
