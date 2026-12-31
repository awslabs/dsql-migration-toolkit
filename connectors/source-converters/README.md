# Source connector classes

Debezium's own form of some values drops what Full Load writes. This jar sends them in the source
database's own text, so that CDC and Full Load store the same. It also holds the connector classes
that the [cdc-stack template](../../deploy/cdc-stack/README.md) names. The value classes run inside
the Debezium source connector, as two Debezium custom converters and a post-processor:

| Class | What it sends | Setting |
|---|---|---|
| `dev.dsqlmigrator.source.MySqlValueConverter` | A MySQL `JSON` column, in the text that MySQL prints | `server.version`: `5.7`, or `8.0` for every later version |
| `dev.dsqlmigrator.source.PostgresValueConverter` | The digits of a `bit varying`, a `numeric` without a precision with all its zeros, PostgreSQL's text of an array, `money` as `$1,234.50`, and the base type of a domain over `hstore`, `bit(1)`, `char(n)` or `inet` | `text.columns`: a regular expression of the `schema.table.column` names of the `bit varying`, `numeric`, array and `money` columns, and those of a domain over `hstore`, that Aurora DSQL holds as `text`, `varchar` or `char` |
| `dev.dsqlmigrator.source.ReselectTextColumns` | The text of such an array when an `UPDATE` leaves a large value unchanged. It is Debezium's `ReselectColumnsPostProcessor`, which reads the value from the source again, with one more difference: it puts the names of the key's columns and types in quotes, so a key named `"orderId"` finds its row | That class's settings |

The connector classes are Debezium's own connectors with these additions:

| Class | What it adds | Setting |
|---|---|---|
| `dev.dsqlmigrator.source.MySqlSourceConnector` | It creates the CDC topics. Without a stored offset, or with one that is before the start position, it starts at the start position. It works with MySQL 8.4 with `gtid_mode=ON`, and tries again for 30 minutes when the source is away as its task starts | `prepare.topics*` and `start.position.*` for the first two; the others always |
| `dev.dsqlmigrator.source.PostgresSourceConnector` | It creates the CDC topics, and tries again in the same way. It stops when the replication slot is lost | `prepare.topics*` for the first; the other always |

Without these settings, neither creates topics or sets a start position. The sink connector creates the same topics, so
`TopicPrep.java` is in both modules: change both copies together.

Both source plugins, `connectors/plugins/debezium-mysql-plugin.zip` and
`debezium-postgres-plugin.zip`, hold the jar. Start CDC turns the value classes on when the CDC
infrastructure was deployed with plugin version v63 or later (the `SourceValueConverter` and
`SourceTextColumns` parameters of the [cdc-stack template](../../deploy/cdc-stack/README.md)).

## Rebuild the jar

You rebuild it only after you change this module. You need JDK 17 or later and Maven.

1. Run `python3 connectors/source-converters/add_to_plugins.py`. It runs the module's tests, builds
   the jar and puts it into both ZIPs. Another JDK or Maven gives another jar for the same sources.
2. Raise `PLUGIN_VERSION` in `src/dsql_migrator/core/s3_provision.py`, and add its row to
   `SINK_PLUGIN_BUMPS` in `src/dsql_migrator/core/cdc.py`. A deployed CDC stack takes the new
   plugins only with a new version.
3. Commit both ZIPs. A test compares the sources with the jar in them.

## Change the PostgreSQL driver

`pom.xml` names the PostgreSQL JDBC driver that the PostgreSQL source plugin holds. A test compares
the two, so a new version in `pom.xml` alone does not pass.

Debezium 2.7.4 was made for driver 42.6. With 42.7 it needs changes, without which CDC can lose a
committed row or not start. `patch_postgres_plugin.py` makes them, and says why. It also repairs five
faults of Debezium 2.7.4 that stop CDC for every table or store a value wrong.

1. Set `postgresql.version` in `pom.xml`, and add the SHA-256 of that driver to
   `patch_postgres_plugin.py`.
2. Set `JAVA_HOME` to JDK 21.0.3 (Eclipse Temurin), which Debezium was built with, and run
   `python3 connectors/source-converters/patch_postgres_plugin.py`. It stops when the JDK does not
   give Debezium's own classes.
3. Run the plugin in a Kafka Connect worker, with `snapshot.mode` at `initial` and at `never`. No
   test in this repository does that.
4. Raise `PLUGIN_VERSION` as in step 2 above, and commit the ZIP.
