/*
 * Copyright (c) 2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.integrations.destination.azure_data_lake.write

import org.apache.iceberg.DataFile
import org.apache.iceberg.DataFiles
import org.apache.iceberg.PartitionSpec
import org.apache.iceberg.Schema
import org.apache.iceberg.Table
import org.apache.iceberg.catalog.Namespace
import org.apache.iceberg.catalog.TableIdentifier
import org.apache.iceberg.inmemory.InMemoryCatalog
import org.apache.iceberg.types.Types
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

private const val STAGING = "airbyte_staging"
private const val MAIN = "main"

class PrepareStagingBranchTest {
    private lateinit var table: Table

    @BeforeEach
    fun setup() {
        val catalog = InMemoryCatalog().apply { initialize("test", emptyMap()) }
        catalog.createNamespace(Namespace.of("ns"))
        table =
            catalog.createTable(
                TableIdentifier.of("ns", "t"),
                Schema(Types.NestedField.optional(1, "id", Types.LongType.get())),
            )
    }

    private fun file(name: String, rows: Long = 1): DataFile =
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withPath("/$name.parquet")
            .withFileSizeInBytes(10)
            .withRecordCount(rows)
            .build()

    private fun append(name: String) =
        table.newAppend().appendFile(file(name)).toBranch(STAGING).commit()

    private fun promote() = table.manageSnapshots().replaceBranch(MAIN, STAGING).commit()

    private fun compact(vararg names: String) =
        table
            .newRewrite()
            .apply { names.forEach { deleteFile(file(it)) } }
            .addFile(file("compacted", names.size.toLong()))
            .commit()

    private fun filesOnMain() =
        table.newScan().useRef(MAIN).planFiles().use { tasks ->
            tasks.map { it.file().location().removePrefix("/").removeSuffix(".parquet") }.toSet()
        }

    private fun firstSync() {
        table.newAppend().appendFile(file("a")).commit()
        prepareStagingBranch(table, STAGING, MAIN)
        append("b")
        promote()
    }

    @Test
    fun `a compaction between syncs survives the next promotion`() {
        firstSync()
        compact("a", "b")

        prepareStagingBranch(table, STAGING, MAIN)
        append("c")
        promote()

        assertEquals(setOf("compacted", "c"), filesOnMain())
    }

    @Test
    fun `rows of a sync that was never promoted are kept`() {
        firstSync()
        append("unpromoted")

        prepareStagingBranch(table, STAGING, MAIN)
        promote()

        assertEquals(setOf("a", "b", "unpromoted"), filesOnMain())
    }

    @Test
    fun `unpromoted rows win over a compaction of main`() {
        firstSync()
        append("unpromoted")
        compact("a", "b")

        prepareStagingBranch(table, STAGING, MAIN)
        promote()

        assertEquals(setOf("a", "b", "unpromoted"), filesOnMain())
    }

    @Test
    fun `works on an empty table and when only staging exists`() {
        prepareStagingBranch(table, STAGING, MAIN)
        append("a")
        prepareStagingBranch(table, STAGING, MAIN)
        table.manageSnapshots().createBranch(MAIN, table.refs()[STAGING]!!.snapshotId()).commit()

        assertEquals(setOf("a"), filesOnMain())
    }
}
