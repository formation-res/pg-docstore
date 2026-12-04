# pg-docstore

[![Build and test](https://github.com/formation-res/pg-docstore/actions/workflows/pr_master.yaml/badge.svg)](https://github.com/formation-res/pg-docstore/actions/workflows/pr_master.yaml)

pg-docstore is a typed document repository for Kotlin/JVM backends, backed by PostgreSQL. If you liked saving whole objects in a NoSQL store and want PostgreSQL transactions and indexes, this is for you. Define a serializable Kotlin model, save it as one JSON document, and read it back as the same type. Nested objects, lists, and maps can live together in a single row.

## The design

pg-docstore takes an opinionated approach to persistence. Skip the ORM mapping and work with documents through a repository. Give each document a stable ID, decide which fields you want to search, and use PostgreSQL to commit related changes together. Your document stores can live alongside relational tables in the same database.

Each store keeps the payload as JSON text alongside columns for IDs, timestamps, tags, and search text. Adding a field to the payload leaves the table layout alone. Your Kotlin serializer still needs to read older documents, so give new fields defaults where appropriate.

This fits records you usually read and write as a unit. If your application is built around relational joins and constraints, JetBrains Exposed offers a Kotlin SQL DSL and entity mapping. Spring Data JPA provides repositories for JPA-managed entities, and jOOQ is an option if you want to build type-safe SQL queries. [JetBrains Exposed](https://www.jetbrains.com/help/exposed/about.html) · [Spring Data JPA](https://spring.io/projects/spring-data-jpa) · [jOOQ](https://www.jooq.org/doc/latest/manual/getting-started/use-cases/jooq-as-a-standalone-sql-builder/)

## What you can do

- **Store and update whole documents.** Use kotlinx.serialization and a typed `DocStore<T>` for CRUD, upserts, and exact ID lookups. The read-modify-write API locks the row while applying your update.
- **Commit changes across stores.** Write to several document types and tables in one PostgreSQL transaction when their stores share a data source.
- **Query in PostgreSQL.** Compose filters on IDs, extracted tags, update timestamps, and selected fields inside the JSON. Find, count, page through, or atomically delete matching documents.
- **Add basic text search.** Supply a text extractor for fuzzy matching backed by a PostgreSQL `pg_trgm` index. Fuzzy results rank by similarity. Exact tags have a separate index.
- **Work with coroutines.** Use suspend functions and Kotlin `Flow`. The library runs blocking JDBC work on Java virtual threads and can cancel in-flight statements.
- **Process documents in bulk.** Batch writes and ID lookups, page by cursor, or stream a table for an export or a search index. Re-extract tags and text when you change what the application searches.

## Project status

FORMATION uses pg-docstore in its backend for users, groups, and geoobjects. PostgreSQL handles document storage and lookups. We also use Elasticsearch for richer search and aggregations. The library is MIT-licensed, and version 1.3.4 is available from the public FORMATION Maven repository. [Releases](https://github.com/formation-res/pg-docstore/releases)

The library targets Java 25. CI builds on JDK 25 and runs the integration tests against PostgreSQL 18. Schema setup requires the PostgreSQL `pg_trgm` extension.

## Install with Gradle

Add the FORMATION repository to your Gradle repository configuration.

```kotlin
repositories {
    mavenCentral()
    maven("https://maven.tryformation.com/releases") {
        content {
            includeGroup("com.tryformation")
            includeGroup("com.jillesvangurp")
        }
    }
}
```

Add the dependency to your Kotlin/JVM module. Apply the `org.jetbrains.kotlin.plugin.serialization` plugin at the same version as your Kotlin plugin to use the `@Serializable` models below.

```kotlin
dependencies {
    implementation("com.tryformation:pg-docstore:1.3.4")
}
```

## Usage

### Connecting to the database

Use your application's PostgreSQL JDBC `DataSource` or create a HikariCP pool with
`connectionPool`. Run the setup calls from a coroutine.

```kotlin
val connectionPool = connectionPool(
  jdbcUrl = "jdbc:postgresql://localhost:5432/docstore",
  username = "postgres",
  password = "secret",
)
val tableName = "docs"
connectionPool.createDocStoreTable(tableName)
```

`createDocStoreTable` creates the table and indexes if needed. If your application role
cannot install extensions, have a database administrator enable `pg_trgm` first.
Reuse the pool for the lifetime of your application and close it on shutdown.

### Creating a store

Annotate your document model with `@Serializable` so kotlinx.serialization can generate its serializer.

```kotlin
@Serializable
data class MyModel(
  val title: String,
  val description: String? = null,
  val categories: List<String> = listOf(),
  val id: String = UUID.randomUUID().toString(),
)
```

Pass the serializer and decide what to use as the document ID, search text, and exact-match tags.

```kotlin
val store = DocStore(
  dataSource = connectionPool,
  serializationStrategy = MyModel.serializer(),
  tableName = tableName,
  idExtractor = MyModel::id,
  textExtractor = { listOfNotNull(it.title, it.description).joinToString(" ") },
  tagExtractor = MyModel::categories
)
```

The default ID extractor looks for an `id` property. Passing a property reference makes the
choice explicit. The optional text and tag extractors populate indexed columns alongside the
JSON payload. Here the title and description are searchable text, and categories are tags.

### Create, read, update, and delete

```kotlin
val draft = MyModel(
  title = "Draft release notes",
  description = "Changes in the next release",
  categories = listOf("release"),
)
store.create(draft)

val saved = store.getById(draft.id)
check(saved == draft)

val published = store.update(draft.id) { current ->
  current.copy(title = "Release notes")
}
check(published.title == "Release notes")

store.delete(draft.id)
check(store.getById(draft.id) == null)
```

`create(document)` expects a new ID. Pass `onConflictUpdate = true` to upsert a whole
document, or use `update(id) { … }` to change the current value in a transaction.

### Multi-get

You can get multiple documents in one go like this:

```kotlin
store.create(MyModel(id = "1", title = "Foo"))
store.create(MyModel(id = "2", title = "Bar"))
val docs =
  store.multiGetById(listOf("1", "2"))
println(docs.map { it.title })
```

This prints:

```text
[Foo, Bar]
```

Use `multiGetByIdFlow` when the caller consumes documents incrementally.

```kotlin
store.multiGetByIdFlow(ids, batchSize = 50).collect { document ->
  process(document)
}
```

The flow loads the next batch on demand. An unbound store returns the connection
before emitting documents. Missing IDs are omitted, duplicates are read once,
and the order within a batch is unspecified. Use `multiGetEntryByIdFlow` when
you need the storage ID or row metadata. Collect transaction-bound flows within
the transaction.

### Batch deletion

Use `store.deleteByIds(listOf("id-1", "id-2"))` to delete known IDs in one atomic statement.
It returns a `Long` count of deleted rows. Missing IDs are ignored and duplicates count once.
Empty input returns zero without opening a connection. Inside `transact`, use the supplied store
to include the deletion in that transaction.

IDs are bound as one PostgreSQL array, so large batches do not need a placeholder per ID or
commit in chunks. The array is held in memory and must fit PostgreSQL's array and message size limits.
The database may reject requests with too many IDs or excessively long IDs. Use your discretion when
choosing a batch size: memory use, execution time, and lock duration depend on your data and workload.

### Bulk inserting documents

Use `bulkInsert` to upsert documents in batches. It accepts an iterable, a sequence, or
a flow, so you can feed it documents as you read or transform them.

```kotlin

// you can also do bulk inserts using flows or lists
flow {
  repeat(200) { index ->
    emit(
      MyModel(
        title = "Bulk $index",
        description = "A bulk inserted doc #$index",
        categories = listOf("bulk")
      )
    )
  }
}.let { f ->
  // bulk insert 40 at a time
  store.bulkInsert(flow = f, chunkSize = 40)
}
```

### Querying

List recent documents, filter by tag, or stream matches for a job such as an export.
Use `count` when you only need the row count.

```kotlin

val recent = store.documentsByRecency(limit = 5)
println("Recent documents returned: ${recent.size}")
// we can also scroll through the entire table
// and count the number of documents in the flow
println(
  "Total documents: ${
    // returns a Flow<T>
    store.documentsByRecencyScrolling(
      // fetch pages of 5 rows
      fetchSize = 5
    ).count()
  }"
)
println(store.count())

// Filter on tags populated by tagExtractor.
println(
  "Just the bulk tagged documents: ${
    store.documentsByRecencyScrolling(
      // filters on the extracted tags
      tags = listOf("bulk")
    ).count()
  }"
)

```

This prints:

```text
Recent documents returned: 5
Total documents: 202
202
Just the bulk tagged documents: 200
```

Pass a search string to match against the text produced by your `textExtractor`.
PostgreSQL's trigram similarity ranks fuzzy matches, which is useful for short names,
codes, and fragments of words. Raise the similarity threshold for stricter matching.

```kotlin

store.create(MyModel("The quick brown fox"))
// or search on the extracted text
println("Found:")
val matches = store.documentsByRecency(
  query = "brown fox",
  similarityThreshold = 0.3,
  limit = 5
)
check(matches.single().title == "The quick brown fox")
matches.forEach { println(it.title) }
```

This prints:

```text
Found:
The quick brown fox
```

### Composing filters

Compose exact tag, storage ID, and update timestamp predicates with `allOf`, `anyOf`, and `not`.
Tags come from the store's `tagExtractor`. PostgreSQL can use the standard GIN tags index for positive
exact tag predicates. `idsIn` matches the row ID, which can differ from the document's ID.
`updatedAt` filters the row's update timestamp using inclusive bounds.

This filter matches bulk documents and excludes anything tagged as archived or a draft.

```kotlin
val filter = allOf(
  tagsAll("bulk"),
  not(tagsAny("archived", "draft")),
)

val documents = store.find(filter, limit = 20)
val total = store.count(filter)
val first = store.pageIds(filter, limit = 100)
val second = first.nextCursor?.let {
  store.pageIds(filter, after = it, limit = 100)
}
```

`find` applies the filter before the limit and sorts by storage ID by default. Use
`DocOrder.UpdatedAtAscending` to sort by update time and then storage ID.
The offset overload accepts `DocSort.DocumentTime` for payload timestamps, with
nulls last and storage ID as the tie breaker. Prefer cursor pages for large traversals.

Use `stringsMatch` for exact, prefix or wildcard matches on a `DocStringSource`.
Document paths are literal key segments; `"*"` expands an array. For example,
`DocStringSource.Document(listOf("asset", "codes", "*", "value"))` selects nested code values.
Wildcards use `*` and `?`; backslash escapes the next character. Exact alternatives
are bound as an array, including large batches. `excludedPrefixes` excludes individual
values, and `matchMissing` includes null source values such as legacy extracted text.
Document paths producing no values still do not match.

`documentTime(path, comparison, value)` compares a payload timestamp independently
of the storage update timestamp. These document predicates may scan JSON; prefer exact
indexed tags and IDs, or combine payload checks with a selective indexed filter.
Extracted text uses LIKE/ILIKE directly so both case-sensitive and insensitive matching
can use its existing trigram index. Exact extracted-tag matching uses the tags GIN operators.
For tag-text candidate filters, callers must ensure extracted text contains the queried tags
and retain per-tag checks for exact membership.

`deleteMatching(filter)` matches and deletes atomically in one SQL statement. It
participates in the bound transaction and returns the deleted row count. An empty
`allOf()` matches every row, including for deletion; callers must supply their scope.

`count(filter)` counts matching rows in PostgreSQL. `pageIds` reads storage IDs and their cursor
columns, and `pageDocuments` returns decoded documents using the same cursor. Both page methods
sort by ascending update timestamp and storage ID, with null timestamps last. Pass the returned
cursor with the same filter until it is null. Each call outside a transaction releases its
connection before returning. Separate calls can observe concurrent changes. A fixed update-time
upper bound limits the scan, while transaction isolation determines whether pages share a snapshot.

An empty `allOf` or `tagsAll` matches every row. An empty `anyOf`, `tagsAny`, or `idsIn` matches
zero rows. A row with null tags fails a nonempty positive tag filter and matches its negation.
An update-time filter with a bound excludes rows with a null update timestamp.

Use the bound store to run these operations inside a transaction. Alternative `IDocStore`
implementations can opt in by overriding the new methods.

### Transactions

Single-statement writes commit automatically. Use `transact` to group operations atomically.
Updates lock the document row before running your callback and join the enclosing transaction.
Bulk inserts commit each chunk independently unless explicitly wrapped in `transact`.

Use the bound store that `transact` supplies, and keep update callbacks short because they hold
a row lock. To write across tables, import the `com.tryformation.pgdocstore.transact` extension
and bind each store inside `DataSource.transact`.

For example, save a document and its audit entry in one transaction.

```kotlin
@Serializable
data class AuditEntry(
  val id: String,
  val documentId: String,
  val action: String,
)

connectionPool.createDocStoreTable("doc_audit")
val auditStore = DocStore(
  dataSource = connectionPool,
  serializationStrategy = AuditEntry.serializer(),
  tableName = "doc_audit",
  idExtractor = AuditEntry::id,
)

val document = MyModel(title = "Quarterly report")
val audit = AuditEntry(UUID.randomUUID().toString(), document.id, "created")
connectionPool.transact {
  bind(store).create(document)
  bind(auditStore).create(audit)
}
check(store.getById(document.id) == document)
check(auditStore.getById(audit.id) == audit)
```

All participating stores must be concrete `DocStore<T>` instances created with the exact same
`DataSource` instance. `bind` returns an `IDocStore<T>` that uses the transaction connection and
keeps the original store's configuration.

The block returns its result and commits all bound-store writes together. An exception or cancellation
rolls them back together. Bound stores and transaction scopes expire when the block ends; later use
throws `IllegalStateException`, including collecting a flow obtained inside the block.
Use bound stores sequentially and finish collecting a cursor flow before another operation on the
same transaction connection. Concurrent operations on bound stores are unsupported.

Calling `transact` on a bound store joins the transaction without a savepoint or independent commit.
Catching an application exception inside the block does not itself mark the transaction for rollback;
PostgreSQL errors can still leave the transaction aborted. A new `dataSource.transact` call always
starts an independent transaction, including when nested. Use the existing bindings to participate
in the outer transaction. Stores already bound to another transaction or connection are rejected.

JDBC statements respond to coroutine cancellation, and transactions check cancellation before committing.
Cancellation or a connection failure during commit can still leave the outcome uncertain; retries need
to be idempotent.

```kotlin
store.transact { tStore ->
  // everything you do with tStore is
  // one big transaction
  tStore.create(
    MyModel(
      title = "One more",
      categories = listOf("transaction1")
    )
  )
  tStore.create(
    MyModel(
      title = "And this one too",
      categories = listOf("transaction1")
    )
  )
}
println(
  "Both docs exist: ${
    store.documentsByRecency(tags = listOf("transaction1")).count()
  } after the transaction"
)
```

This prints:

```text
Both docs exist: 2 after the transaction
```

In case of an exception, there is a rollback.

```kotlin
// rollbacks happen if there are exceptions
val another = MyModel(
  title = "Transactional",
  description = "yet another document",
  categories = listOf("foo")
)
runCatching {
  store.transact { tStore ->
    tStore.create(another)

    println(
      "in the transaction it exists as: ${
        tStore.getById(another.id)?.title
      }"
    )
    // simulate an error
    // causes a rollback and rethrows
    error("oopsie")
  }
}
// prints null because the transaction was rolled back
println("after the rollback ${store.getById(another.id)?.title}")
```

This prints:

```text
in the transaction it exists as: Transactional
after the rollback null
```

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

This readme is generated with [kotlin4example](https://github.com/jillesvangurp/kotlin4example)

