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
