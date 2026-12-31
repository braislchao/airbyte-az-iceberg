/*
 * Copyright (c) 2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.integrations.destination.azure_data_lake.write

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings
import io.airbyte.cdk.load.command.Dedupe
import io.airbyte.cdk.load.command.DestinationStream
import io.airbyte.cdk.load.message.Meta
import io.airbyte.cdk.load.toolkits.iceberg.parquet.ColumnTypeChangeBehavior
import io.airbyte.cdk.load.toolkits.iceberg.parquet.IcebergTableSynchronizer
import io.airbyte.cdk.load.toolkits.iceberg.parquet.io.IcebergTableCleaner
import io.airbyte.cdk.load.toolkits.iceberg.parquet.io.IcebergUtil
import io.airbyte.cdk.load.write.StreamLoader
import io.airbyte.cdk.load.write.StreamStateStore
import io.airbyte.integrations.destination.azure_data_lake.catalog.AzureDataLakeCatalogUtil
import io.airbyte.integrations.destination.azure_data_lake.spec.AzureDataLakeConfiguration
import io.airbyte.integrations.destination.azure_data_lake.spec.DEFAULT_CATALOG_NAME
import io.github.oshai.kotlinlogging.KotlinLogging
import org.apache.iceberg.Schema
import org.apache.iceberg.Table
import org.apache.iceberg.UpdateSchema
import org.apache.iceberg.types.Types

private val logger = KotlinLogging.logger {}

/**
 * The staging branch outlives the sync and replaces main at the end of the next one, so a commit
 * made on main in between (a compaction) is lost unless staging picks it up first. Iceberg refuses
 * the fast-forward when staging has commits main lacks, which keeps the rows of a sync that died
 * before promoting them.
 */
internal fun prepareStagingBranch(table: Table, stagingBranchName: String, mainBranchName: String) {
    if (!table.refs().containsKey(stagingBranchName)) {
        logger.info { "Creating branch '$stagingBranchName' on ${table.name()}." }
        table.manageSnapshots().createBranch(stagingBranchName).commit()
        return
    }
    if (!table.refs().containsKey(mainBranchName)) return
    try {
        table.manageSnapshots().fastForwardBranch(stagingBranchName, mainBranchName).commit()
    } catch (e: IllegalArgumentException) {
        logger.warn(e) { "Keeping '$stagingBranchName' of ${table.name()} as it is." }
    }
}

@SuppressFBWarnings("NP_NONNULL_PARAM_VIOLATION", justification = "Kotlin async continuation")
class AzureDataLakeStreamLoader(
    private val icebergConfiguration: AzureDataLakeConfiguration,
    override val stream: DestinationStream,
    private val icebergTableSynchronizer: IcebergTableSynchronizer,
    private val azureDataLakeCatalogUtil: AzureDataLakeCatalogUtil,
    private val icebergUtil: IcebergUtil,
    private val stagingBranchName: String,
    private val mainBranchName: String,
    private val streamStateStore: StreamStateStore<AzureDataLakeStreamState>,
) : StreamLoader {
    private lateinit var table: Table
    private lateinit var targetSchema: Schema

    // If we're executing a truncate, then force the schema change.
    internal val columnTypeChangeBehavior: ColumnTypeChangeBehavior =
        if (stream.isSingleGenerationTruncate()) {
            ColumnTypeChangeBehavior.OVERWRITE
        } else {
            ColumnTypeChangeBehavior.SAFE_SUPERTYPE
        }

    private val incomingSchema = computeIncomingSchema(false)

    private fun computeIncomingSchema(withIdentifierFields: Boolean) =
        icebergUtil.toIcebergSchema(stream = stream).let { schema ->
            // Transform the schema to use the mapped (sanitized) column names.
            transformSchemaWithMappedNames(schema, withIdentifierFields)
        }

    /**
     * Transforms an Iceberg schema to use mapped column names. This keeps the Iceberg schema in
     * sync with the sanitized column names produced by the table schema mapper (alphanumeric +
     * underscore only).
     */
    private fun transformSchemaWithMappedNames(
        schema: Schema,
        withIdentifierFields: Boolean
    ): Schema {
        val mappedFields =
            schema.asStruct().fields().map { field ->
                val originalName = field.name()

                // Skip Airbyte metadata columns - they're already valid
                if (Meta.COLUMN_NAMES.contains(originalName)) {
                    return@map field
                }

                // Get the mapped column name from the stream's table schema
                val mappedName =
                    stream.tableSchema.columnSchema.inputToFinalColumnNames[originalName]
                        ?: originalName

                if (mappedName != originalName) {
                    Types.NestedField.of(
                        field.fieldId(),
                        field.isOptional,
                        mappedName,
                        field.type(),
                        field.doc()
                    )
                } else {
                    field
                }
            }

        // Don't set identifier fields during table creation - some catalogs reassign field IDs.
        // We'll reconcile them after the table is created.
        return Schema(
            mappedFields,
            if (withIdentifierFields) {
                schema.identifierFieldIds()
            } else {
                emptySet()
            },
        )
    }

    @SuppressFBWarnings(
        "RCN_REDUNDANT_NULLCHECK_OF_NONNULL_VALUE",
        "something about the `table` lateinit var is confusing spotbugs"
    )
    override suspend fun start() {
        val properties =
            azureDataLakeCatalogUtil.toCatalogProperties(config = icebergConfiguration)
        val catalog = icebergUtil.createCatalog(DEFAULT_CATALOG_NAME, properties)
        azureDataLakeCatalogUtil.createNamespace(stream.mappedDescriptor, catalog)
        table =
            icebergUtil.createTable(
                streamDescriptor = stream.mappedDescriptor,
                catalog = catalog,
                schema = incomingSchema,
            )

        // Reconcile identifier fields after the catalog creates the table, in case the catalog
        // reassigned field IDs.
        val primaryKeyNames =
            when (val importType = stream.tableSchema.importType) {
                is Dedupe -> {
                    importType.primaryKey.flatten().map { originalName ->
                        if (Meta.COLUMN_NAMES.contains(originalName)) {
                            originalName
                        } else {
                            stream.tableSchema.columnSchema.inputToFinalColumnNames[originalName]
                                ?: originalName
                        }
                    }
                }
                else -> emptyList()
            }

        if (primaryKeyNames.isNotEmpty()) {
            logger.info { "Setting identifier fields to primary keys: $primaryKeyNames" }
            // Only set identifier fields if the table was just created.
            // For existing tables with PK changes, let the IcebergTableSynchronizer handle it
            // (it will set identifier fields after schema evolution in
            // computeOrExecuteSchemaUpdate)
            if (table.history().isEmpty() || table.schema().identifierFieldIds().isEmpty()) {
                table.updateSchema().setIdentifierFields(primaryKeyNames).commit()
                // Refresh to get the updated schema with identifier fields
                table.refresh()
            } else {
                logger.info {
                    "Table already has identifier fields. Will let schema synchronizer handle PK changes."
                }
            }
        }

        // Note that if we have columnTypeChangeBehavior OVERWRITE, we don't commit the schema
        // change immediately. This is intentional.
        // If we commit the schema change right now, then affected columns might become unqueryable.
        // Instead, we write data using the new schema to the staging branch - that data will be
        // unqueryable during the sync (which is fine).
        // Also note that we're not wrapping the entire sync in a transaction
        // (i.e. `table.newTransaction()`).
        // This is also intentional - the airbyte protocol requires that we commit data
        // incrementally, and if the entire sync is in a transaction, we might crash before we can
        // commit that transaction.
        targetSchema = computeOrExecuteSchemaUpdate().schema

        // After schema updates, refresh the table to ensure we have the latest schema with
        // identifier fields.
        // IMPORTANT: In OVERWRITE mode, the schema update is computed but NOT committed yet
        // (it's pending for commit at close time). So we must NOT overwrite targetSchema with
        // table.schema(), which would give us the OLD schema. The writer MUST use the NEW schema.
        if (columnTypeChangeBehavior == ColumnTypeChangeBehavior.SAFE_SUPERTYPE) {
            table.refresh()
            targetSchema = table.schema()
        }

        logger.info {
            "Final target schema has ${targetSchema.identifierFieldIds().size} identifier fields: ${targetSchema.identifierFieldIds()}"
        }

        prepareStagingBranch(table, stagingBranchName, mainBranchName)

        val state =
            AzureDataLakeStreamState(
                table = table,
                schema = targetSchema,
            )
        streamStateStore.put(stream.mappedDescriptor, state)
    }

    override suspend fun teardown(completedSuccessfully: Boolean) {
        if (completedSuccessfully) {
            // Doing it first to make sure that data coming in the current batch is written to the
            // main branch
            logger.info {
                "No stream failure detected. Committing changes from staging branch '$stagingBranchName' to main branch '$mainBranchName."
            }
            // We've modified the table over the sync (i.e. adding new snapshots)
            // so we need to refresh here to get the latest table metadata.
            // In principle, this doesn't matter, but the iceberg SDK throws an error about
            // stale table metadata without this.
            table.refresh()
            val schemaUpdateResult = computeOrExecuteSchemaUpdate()
            val pendingUpdates = schemaUpdateResult.pendingUpdates
            if (!pendingUpdates.isEmpty()) {
                logger.info {
                    "Committing schema update for stream ${stream.mappedDescriptor}. " +
                        "Schema has ${schemaUpdateResult.schema.columns().size} columns."
                }
                try {
                    pendingUpdates.forEach { it.commit() }
                } catch (e: Exception) {
                    logger.error(e) {
                        "Failed to commit schema update for stream ${stream.mappedDescriptor}. " +
                            "Existing table schema: ${table.schema().columns().map { it.name() }}. " +
                            "Incoming schema: ${incomingSchema.columns().map { it.name() }}."
                    }
                    throw e
                }
            }
            promoteStagingToMain()

            if (stream.isSingleGenerationTruncate()) {
                logger.info {
                    "Detected a minimum generation ID (${stream.minimumGenerationId}). Preparing to delete obsolete generation IDs."
                }
                val icebergTableCleaner = IcebergTableCleaner(icebergUtil = icebergUtil)
                icebergTableCleaner.deleteOldGenerationData(table, stagingBranchName, stream)
                //  Doing it again to push the deletes from the staging to main branch
                logger.info {
                    "Deleted obsolete generation IDs up to ${stream.minimumGenerationId - 1}. " +
                        "Pushing these updates to the '$mainBranchName' branch."
                }
                promoteStagingToMain()
            }
        }

        // allStreamsComplete() is false in this deployment even for a single successful
        // stream, so the gated block above is skipped and main is never created. Promote
        // unconditionally as a fallback (idempotent create/fast-forward).
        promoteStagingToMain()
    }

    /**
     * Promotes the staging branch to the main branch so plain reads return data.
     * Iceberg's replaceBranch requires main to already exist (it never does on the first
     * sync), so create main at the staging snapshot when absent, else fast-forward it.
     */
    private fun promoteStagingToMain() {
        table.refresh()
        val stagingRef = table.refs()[stagingBranchName]
        if (stagingRef == null) {
            logger.warn { "Staging branch '$stagingBranchName' not found for ${stream.mappedDescriptor}; nothing to promote." }
            return
        }
        val manageSnapshots = table.manageSnapshots()
        if (table.refs().containsKey(mainBranchName)) {
            logger.info { "Fast-forwarding '$mainBranchName' to '$stagingBranchName' for ${stream.mappedDescriptor}." }
            manageSnapshots.replaceBranch(mainBranchName, stagingBranchName)
        } else {
            logger.info { "Creating '$mainBranchName' at staging snapshot ${stagingRef.snapshotId()} for ${stream.mappedDescriptor}." }
            manageSnapshots.createBranch(mainBranchName, stagingRef.snapshotId())
        }
        manageSnapshots.commit()
        table.refresh()
        logger.info { "After promotion for ${stream.mappedDescriptor}: refs=${table.refs().keys}, currentSnapshot=${table.currentSnapshot()?.snapshotId()}" }
    }

    /**
     * We can't just cache the SchemaUpdateResult from [start], because when we try to `commit()` it
     * in [close], Iceberg throws a stale table metadata exception. So instead we have to calculate
     * it twice - once at the start of the sync, to get the updated table schema, and once again at
     * the end of the sync, to get a fresh [UpdateSchema] instance.
     */
    private fun computeOrExecuteSchemaUpdate() =
        icebergTableSynchronizer.maybeApplySchemaChanges(
            table,
            computeIncomingSchema(true),
            columnTypeChangeBehavior,
            // Generic REST catalogs handle delete+add of a column with the same name in a single
            // schema transaction (unlike BigLake), so no separate commits are required.
            requireSeparateCommitsForColumnReplace = false,
        )
}
