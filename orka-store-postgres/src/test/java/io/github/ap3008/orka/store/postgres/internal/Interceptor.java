package io.github.ap3008.orka.store.postgres.internal;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.util.function.UnaryOperator;
import javax.sql.DataSource;

/**
 * Lets a test change the store's SQL, act right before it commits, and see its connection after.
 */
final class Interceptor {

  UnaryOperator<String> sql = UnaryOperator.identity();
  Runnable beforeCommit = () -> {};

  /** If set, every caller gets this connection, and closing it does nothing, as in a pool. */
  Connection pooled;

  DataSource over(DataSource database) {
    return proxy(
        DataSource.class,
        (proxy, method, arguments) ->
            intercept(pooled != null ? pooled : database.getConnection()));
  }

  private Connection intercept(Connection connection) {
    return proxy(
        Connection.class,
        (proxy, method, arguments) -> {
          if (method.getName().equals("prepareStatement")) {
            arguments[0] = sql.apply((String) arguments[0]);
          } else if (method.getName().equals("commit")) {
            beforeCommit.run();
          } else if (method.getName().equals("close") && pooled != null) {
            return null;
          }
          return invoke(connection, method, arguments);
        });
  }

  static Object invoke(Connection connection, Method method, Object[] arguments) throws Throwable {
    try {
      return method.invoke(connection, arguments);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }

  static <T> T proxy(Class<T> type, InvocationHandler handler) {
    return type.cast(
        Proxy.newProxyInstance(Interceptor.class.getClassLoader(), new Class<?>[] {type}, handler));
  }
}
