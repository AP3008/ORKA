package io.github.ap3008.orka.store.postgres.internal;

import io.github.ap3008.orka.core.internal.HoldStore;
import io.github.ap3008.orka.core.internal.LeaseStore;
import io.github.ap3008.orka.core.internal.OperatorStore;
import io.github.ap3008.orka.core.testing.OperatorStoreContract;
import java.sql.SQLException;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class PostgresOperatorStoreTest extends OperatorStoreContract {

  private static DataSource database;

  @BeforeAll
  static void createTables() throws SQLException {
    database = TestDatabase.create("operators");
    PostgresSchema.migrate(database);
  }

  @AfterEach
  void empty() throws SQLException {
    TestDatabase.empty(database);
  }

  @Override
  protected HoldStore holds() {
    return new PostgresHoldStore(database);
  }

  @Override
  protected LeaseStore leases() {
    return new PostgresHoldStore(database);
  }

  @Override
  protected OperatorStore operators() {
    return new PostgresHoldStore(database);
  }
}
