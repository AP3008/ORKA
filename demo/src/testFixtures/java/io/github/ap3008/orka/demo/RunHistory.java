package io.github.ap3008.orka.demo;

import io.github.ap3008.orka.core.testing.OrderChecker.Event;
import io.github.ap3008.orka.demo.Kill.Death;
import io.github.ap3008.orka.demo.KillHistory.Claim;
import io.github.ap3008.orka.demo.KillHistory.LoggedRun;
import io.github.ap3008.orka.store.postgres.internal.PostgresSchema;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;

/** The tables in which {@link KillableApp} and PostgreSQL note what each app did. */
final class RunHistory {

  /**
   * A sequence numbers every step of the history, because a clock can step back. The times are only
   * for people and for durations of seconds. The triggers note which app, by its connection's name,
   * takes a partition over or changes a lease, in the same transaction, and whether the lease
   * before it had expired. Another one notes that a run writes to the ledger, also if the event is
   * already there.
   */
  private static final String TABLES =
      """
      create sequence step;
      create table apps (name text primary key, died bigint, death_time timestamptz);
      create table failures (active boolean not null);
      insert into failures values (true);
      create table runs (
        id bigserial primary key,
        customer text not null,
        sequence_number bigint not null,
        topic text not null,
        partition int not null,
        app text not null,
        worker boolean not null,
        started bigint not null default nextval('step'),
        finished bigint,
        time timestamptz not null default clock_timestamp(),
        finish_time timestamptz,
        effect bigint,
        succeeded boolean not null default false
      );
      create index on runs (customer, sequence_number);
      create index on runs (app);
      create function log_effect() returns trigger language plpgsql as $$
        begin
          update runs set effect = nextval('step')
          where customer = new.customer and sequence_number = new.sequence_number
            and app = current_setting('application_name') and finished is null;
          return new;
        end $$;
      create trigger log_effect before insert on ledger
        for each row execute function log_effect();
      create table claims (
        partition int not null,
        customer text,
        app text not null default current_setting('application_name'),
        expired boolean,
        step bigint not null default nextval('public.step'),
        time timestamptz not null default clock_timestamp()
      );
      create function log_owner() returns trigger language plpgsql as $$
        begin
          insert into public.claims (partition) values (new.partition);
          return null;
        end $$;
      create function log_lease() returns trigger language plpgsql as $$
        begin
          insert into public.claims (partition, customer, expired)
          values (new.partition, convert_from(new.record_key, 'UTF8'), old.lease_until <= now());
          return null;
        end $$;
      create trigger log_owner after insert or update of epoch on orka.partition_claim
        for each row execute function log_owner();
      create trigger log_lease after update of lease_token on orka.held_key
        for each row when (old.lease_token is distinct from new.lease_token)
        execute function log_lease();
      """;

  private RunHistory() {}

  /** Creates these tables in an empty database, and those of the demo and ORKA. */
  static JdbcTemplate create(DriverManagerDataSource database) {
    new ResourceDatabasePopulator(new ClassPathResource("schema.sql")).execute(database);
    PostgresSchema.migrate(database);
    var jdbc = new JdbcTemplate(database);
    jdbc.execute(TABLES);
    return jdbc;
  }

  static List<LoggedRun> runs(JdbcTemplate jdbc) {
    return jdbc.query(
        """
        select *, coalesce(finished, greatest(started, died)) as ended
        from runs join apps on name = app order by id
        """,
        (row, i) ->
            new LoggedRun(
                new Event(row.getString("customer"), row.getLong("sequence_number")),
                row.getString("topic"),
                row.getInt("partition"),
                row.getString("app"),
                row.getBoolean("worker"),
                step(row, "started"),
                step(row, "ended"),
                time(row, "finish_time"),
                row.getObject("effect") != null,
                row.getBoolean("succeeded")));
  }

  /** The apps that died, in that order. */
  static List<Death> deaths(JdbcTemplate jdbc) {
    return jdbc.query(
        "select * from apps where died is not null order by died",
        (row, i) -> new Death(row.getString("name"), step(row, "died"), time(row, "death_time")));
  }

  static List<Claim> claims(JdbcTemplate jdbc) {
    return jdbc.query(
        "select * from claims",
        (row, i) ->
            new Claim(
                row.getInt("partition"),
                row.getString("customer"),
                row.getString("app"),
                step(row, "step")));
  }

  /** The order checker compares times, so each step becomes a millisecond. */
  private static Instant step(ResultSet row, String column) throws SQLException {
    return Instant.ofEpochMilli(row.getLong(column));
  }

  private static Instant time(ResultSet row, String column) throws SQLException {
    var time = row.getTimestamp(column);
    return time == null ? null : time.toInstant();
  }

  /** Writes each table to a file of its own. */
  static void save(JdbcTemplate jdbc, Path directory) throws IOException {
    for (var table :
        List.of(
            "apps",
            "runs",
            "ledger",
            "claims",
            "orka.partition_claim",
            "orka.held_key",
            "orka.held_event")) {
      var rows = jdbc.queryForList("select t::text from " + table + " t", String.class);
      Files.write(directory.resolve(table + ".txt"), rows);
    }
  }
}
