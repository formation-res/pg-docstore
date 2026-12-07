@file:Suppress("NAME_SHADOWING")

package com.tryformation.pgdocstore.docs

import com.jillesvangurp.kotlin4example.SourceRepository
import com.tryformation.pgdocstore.DocStore
import com.tryformation.pgdocstore.allOf
import com.tryformation.pgdocstore.connectionPool
import com.tryformation.pgdocstore.createDocStoreTable
import com.tryformation.pgdocstore.dropDocStoreTable
import com.tryformation.pgdocstore.not
import com.tryformation.pgdocstore.tagsAll
import com.tryformation.pgdocstore.tagsAny
import com.tryformation.pgdocstore.transact
import java.io.File
import java.util.UUID
import kotlinx.coroutines.flow.count
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.Serializable
import io.github.oshai.kotlinlogging.KotlinLogging
import org.junit.jupiter.api.Test

private val logger = KotlinLogging.logger { }
const val githubLink = "https://github.com/formation-res/pg-docstore"

val sourceGitRepository = SourceRepository(
    repoUrl = githubLink,
    sourcePaths = setOf("src/main/kotlin", "src/test/kotlin")
)

class DocGenerationTest {

    @Test
    fun `generate docs`() {
        File(".", "README.md").writeText(
            "# pg-docstore\n\n" + generateReadme().value
        )
    }
}

val tableName = "docs"

@Suppress("UNUSED_VARIABLE")
private fun generateReadme() = sourceGitRepository.md {
    logger.info { "creating connection" }

    val connectionPool = connectionPool(
        jdbcUrl = System.getProperty("pgdocstore.test.jdbcUrl", "jdbc:postgresql://localhost:55432/docstore")
    )

    logger.info { "creating store" }

    runBlocking {
        connectionPool.dropDocStoreTable(tableName)
        connectionPool.createDocStoreTable(tableName)
    }
    includeMdFile("intro.md")

    logger.info { "usage" }

    section("Usage") {
        @Serializable
        data class MyModel(
            val title: String,
            val description: String? = null,
            val categories: List<String> = listOf(),
            val id: String = UUID.randomUUID().toString(),
        )

        val store = DocStore(
            dataSource = connectionPool,
            serializationStrategy = MyModel.serializer(),
            tableName = tableName,
            idExtractor = MyModel::id,
            textExtractor = { listOfNotNull(it.title, it.description).joinToString(" ") },
            tagExtractor = MyModel::categories
        )

        subSection("Connecting to the database") {
            +"""
                Use your application's PostgreSQL JDBC `DataSource` or create a HikariCP pool with
                `connectionPool`. Run the setup calls from a coroutine.
            """.trimIndent()

            example(runExample = false) {
                val connectionPool = connectionPool(
                    jdbcUrl = "jdbc:postgresql://localhost:5432/docstore",
                    username = "postgres",
                    password = "secret",
                )
                val tableName = "docs"
                connectionPool.createDocStoreTable(tableName)
            }

            +"""
                `createDocStoreTable` creates the table and indexes if needed. If your application role
                cannot install extensions, have a database administrator enable `pg_trgm` first.
                Reuse the pool for the lifetime of your application and close it on shutdown.
            """.trimIndent()
        }
        logger.info { "store creation" }

        subSection("Creating a store") {
            +"""
                Annotate your document model with `@Serializable` so kotlinx.serialization can generate its serializer.
            """.trimIndent()

            example {
                @Serializable
                data class MyModel(
                    val title: String,
                    val description: String? = null,
                    val categories: List<String> = listOf(),
                    val id: String = UUID.randomUUID().toString(),
                )
            }

            +"""
                Pass the serializer and decide what to use as the document ID, search text, and exact-match tags.
            """.trimIndent()
            example {
                val store = DocStore(
                    dataSource = connectionPool,
                    serializationStrategy = MyModel.serializer(),
                    tableName = tableName,
                    idExtractor = MyModel::id,
                    textExtractor = { listOfNotNull(it.title, it.description).joinToString(" ") },
                    tagExtractor = MyModel::categories
                )
            }
            +"""
                The default ID extractor looks for an `id` property. Passing a property reference makes the
                choice explicit. The optional text and tag extractors populate indexed columns alongside the
                JSON payload. Here the title and description are searchable text, and categories are tags.
            """.trimIndent()
        }

        logger.info { "CRUD" }

        subSection("Create, read, update, and delete") {
            example {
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
            }.result.getOrThrow()

            +"""
                `create(document)` expects a new ID. Pass `onConflictUpdate = true` to upsert a whole
                document, or use `update(id) { … }` to change the current value in a transaction.
            """.trimIndent()
        }
        logger.info { "mget" }

        subSection("Multi-get") {
            +"""
                You can get multiple documents in one go like this:
            """.trimIndent()
            example {
                store.create(MyModel(id = "1", title = "Foo"))
                store.create(MyModel(id = "2", title = "Bar"))
                val docs =
                    store.multiGetById(listOf("1", "2"))
                println(docs.map { it.title })
            }.let {
                +"""
                    This prints:
                """.trimIndent()
                mdCodeBlock(it.stdOut, "text")
            }
            +"""
                Use `multiGetByIdFlow` when the caller consumes documents incrementally.
            """.trimIndent()
            mdCodeBlock("""
                store.multiGetByIdFlow(ids, batchSize = 50).collect { document ->
                    process(document)
                }
            """.trimIndent(), "kotlin")
            +"""
                The flow loads the next batch on demand. An unbound store returns the connection
                before emitting documents. Missing IDs are omitted, duplicates are read once,
                and the order within a batch is unspecified. Use `multiGetEntryByIdFlow` when
                you need the storage ID or row metadata. Collect transaction-bound flows within
                the transaction.
            """.trimIndent()
        }
        subSection("Batch deletion") {
            +"""
                Use `store.deleteByIds(listOf("id-1", "id-2"))` to delete known IDs in one atomic statement.
                It returns a `Long` count of deleted rows. Missing IDs are ignored and duplicates count once.
                Empty input returns zero without opening a connection. Inside `transact`, use the supplied store
                to include the deletion in that transaction.

                IDs are bound as one PostgreSQL array, so large batches do not need a placeholder per ID or
                commit in chunks. The array is held in memory and must fit PostgreSQL's array and message size limits.
                The database may reject requests with too many IDs or excessively long IDs. Use your discretion when
                choosing a batch size: memory use, execution time, and lock duration depend on your data and workload.
            """.trimIndent()
        }
        subSection("Bulk inserting documents") {
            +"""
                Use `bulkInsert` to upsert documents in batches. It accepts an iterable, a sequence, or
                a flow, so you can feed it documents as you read or transform them.
            """.trimIndent()
            example {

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
            }
        }
        logger.info { "querying" }

        subSection("Querying") {
            +"""
                List recent documents, filter by tag, or stream matches for a job such as an export.
                Use `count` when you only need the row count.
            """.trimIndent()

            example {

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

            }.let {
                +"""
                    This prints:
                """.trimIndent()
                mdCodeBlock(it.stdOut, "text")
            }

            +"""
                Pass a search string to match against the text produced by your `textExtractor`.
                PostgreSQL's trigram similarity ranks fuzzy matches, which is useful for short names,
                codes, and fragments of words. Raise the similarity threshold for stricter matching.
            """.trimIndent()
            example {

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
            }.let {
                it.result.getOrThrow()
                +"""
                    This prints:
                """.trimIndent()
                mdCodeBlock(it.stdOut, "text")
            }
        }
        subSection("Composing filters") {
            +"""
                Compose exact tag, storage ID, and update timestamp predicates with `allOf`, `anyOf`, and `not`.
                Tags come from the store's `tagExtractor`. PostgreSQL can use the standard GIN tags index for positive
                exact tag predicates. `idsIn` matches the row ID, which can differ from the document's ID.
                `updatedAt` filters the row's update timestamp using inclusive bounds.

                This filter matches bulk documents and excludes anything tagged as archived or a draft.
            """.trimIndent()

            example {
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
            }

            +"""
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
            """.trimIndent()
        }
        logger.info { "transactions" }

        subSection("Transactions") {
            +"""
                Single-statement writes commit automatically. Use `transact` to group operations atomically.
                Updates lock the document row before running your callback and join the enclosing transaction.
                Bulk inserts commit each chunk independently unless explicitly wrapped in `transact`.

                Use the bound store that `transact` supplies, and keep update callbacks short because they hold
                a row lock. To write across tables, import the `com.tryformation.pgdocstore.transact` extension
                and bind each store inside `DataSource.transact`.

                For example, save a document and its audit entry in one transaction.
            """.trimIndent()

            example {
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
            }.result.getOrThrow()

            +"""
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
                                 
            """.trimIndent()

            example {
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
            }.let {
                +"""
                    This prints:
                """.trimIndent()
                mdCodeBlock(it.stdOut, "text")
            }

            +"""
                In case of an exception, there is a rollback.
            """.trimIndent()

            example {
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
            }.let {
                +"""
                    This prints:
                """.trimIndent()
                mdCodeBlock(it.stdOut, "text")
            }
        }
    }

    includeMdFile("outro.md")

    +"""
        This readme is generated with [kotlin4example](https://github.com/jillesvangurp/kotlin4example)
    """.trimIndent()

    logger.info { "done" }
}
