## Scrolling and re-extraction

Scrolling uses a PostgreSQL cursor with a positive fetch size. The flow holds a connection and transaction
for the duration of collection, including time spent waiting for a slow consumer. Completion and cancellation
close the cursor and release an owned connection. Inside `transact`, the flow reuses the transaction's connection.

`reExtract()` refreshes tags and searchable text in bounded pages. It preserves document JSON, explicit row IDs,
and creation timestamps. By default, refreshed rows receive a new `updated_at` timestamp. Use
`reExtract(preserveTimestamps = true)` to leave timestamps intact and skip rows whose extracted values already
match. Concurrent changes to the JSON and deletions take precedence. Run another pass for any rows skipped
because of concurrent updates. Wrap the call in `transact` when the entire refresh must be atomic.

## Building and testing

Use JDK 25 or newer and Docker Compose. Dependency and plugin versions are in
[`gradle/libs.versions.toml`](gradle/libs.versions.toml).

```sh
./gradlew build dokkaJar
```

Tests start a temporary PostgreSQL 18 container on `localhost:55432` and stop it afterward. To use a dedicated
test database you started yourself, run the following command. Tests create and drop tables. The database
must be named `docstore`, with user `postgres` and password `secret`.

```sh
./gradlew check -PuseExistingPostgres=true -PtestJdbcUrl=jdbc:postgresql://localhost:55432/docstore
```

The tests also generate this README. Edit the prose and Kotlin examples in
[the documentation sources](src/test/kotlin/com/tryformation/pgdocstore/docs) and run the documentation test
to regenerate it.

```sh
./gradlew test --tests '*DocGenerationTest' --rerun
```

## License and contributing

pg-docstore is available under the [MIT License](LICENSE.md). Use the issue tracker to report bugs and
discuss proposed contributions before starting work. [Issue tracker](https://github.com/formation-res/pg-docstore/issues)
