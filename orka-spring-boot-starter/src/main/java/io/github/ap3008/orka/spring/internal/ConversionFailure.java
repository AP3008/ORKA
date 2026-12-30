package io.github.ap3008.orka.spring.internal;

import org.springframework.kafka.listener.adapter.MessagingMessageListenerAdapter;
import org.springframework.kafka.support.converter.ConversionException;
import org.springframework.messaging.MessageHandlingException;
import org.springframework.messaging.converter.MessageConversionException;
import org.springframework.messaging.handler.invocation.InvocableHandlerMethod;
import org.springframework.messaging.handler.invocation.MethodArgumentResolutionException;

/**
 * Tells Spring's failure to convert an event to the handler's parameters from a failure of the
 * handler, which may throw the same types (ADR 0006).
 *
 * <p>Only the stack trace shows whether the handler had been called when an exception was created.
 * It must prove that it had not. Without that proof the failure is an ordinary one, because a retry
 * too many is harmless, and a customer who needs attention for no reason is not.
 */
final class ConversionFailure {

  private static final String ORKA = OrderedRetryListener.class.getName();
  private static final String ADAPTER = MessagingMessageListenerAdapter.class.getName();
  private static final String HANDLER_METHOD = InvocableHandlerMethod.class.getName();

  private ConversionFailure() {}

  /**
   * Whether Spring failed to convert the event before it called the handler. Spring can wrap such a
   * failure once in an exception that it creates later, so the cause counts too.
   *
   * @param failure what the application's listener threw, without any {@code
   *     ListenerExecutionFailedException} around it
   */
  static boolean isBeforeHandler(Throwable failure) {
    var cause = failure.getCause();
    return hasRightType(failure)
        && (wasCreatedBeforeHandler(failure)
            || (cause != null && hasRightType(cause) && wasCreatedBeforeHandler(cause)));
  }

  /** Spring reports a missing header with a {@link MessageHandlingException}. */
  private static boolean hasRightType(Throwable error) {
    return error instanceof MessageConversionException
        || error instanceof ConversionException
        || error instanceof org.springframework.core.convert.ConversionException
        || error instanceof MethodArgumentResolutionException
        || error instanceof MessageHandlingException;
  }

  /**
   * Follows the calls from ORKA inwards, to the first one that converts the event or runs the
   * handler. Later ones say nothing, because a handler can use the same classes of Spring itself.
   */
  private static boolean wasCreatedBeforeHandler(Throwable error) {
    var calls = error.getStackTrace();
    boolean insideOrka = false;
    for (int i = calls.length - 1; i >= 0; i--) {
      var type = calls[i].getClassName();
      var method = calls[i].getMethodName();
      insideOrka |= type.equals(ORKA);
      if (!insideOrka) {
        continue;
      }
      if (type.equals(HANDLER_METHOD) && method.equals("doInvoke")) {
        return false;
      }
      if ((type.equals(ADAPTER) && method.equals("toMessagingMessage"))
          || (type.equals(HANDLER_METHOD) && method.equals("getMethodArgumentValues"))) {
        return true;
      }
    }
    return false;
  }
}
