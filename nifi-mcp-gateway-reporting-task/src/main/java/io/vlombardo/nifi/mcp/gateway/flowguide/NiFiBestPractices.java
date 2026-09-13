package io.vlombardo.nifi.mcp.gateway.flowguide;

/**
 * NiFi flow-building best practices guide and per-request recommended workflow. Ported 1:1
 * (text included) from the Python {@code NiFiBestPractices} in
 * {@code ../NiFi-MCP-Server-cloudera/src/nifi_mcp_server/best_practices.py}.
 */
public final class NiFiBestPractices {

    private NiFiBestPractices() {
    }

    /** Mirrors NiFiBestPractices._suggest_process_group_name(). */
    public static String suggestProcessGroupName(final String description) {
        final String d = description.toLowerCase();
        if (d.contains("etl") || (d.contains("extract") && d.contains("transform"))) {
            return "ETL Pipeline";
        } else if (d.contains("ingest") || d.contains("ingestion")) {
            return "Data Ingestion";
        } else if (d.contains("sql") || d.contains("database") || d.contains("db")) {
            return "Database Integration";
        } else if (d.contains("kafka")) {
            return "Kafka Pipeline";
        } else if (d.contains("s3") || d.contains("storage")) {
            return "Storage Integration";
        } else if (d.contains("api") || d.contains("rest")) {
            return "API Integration";
        } else if (d.contains("file")) {
            return "File Processing";
        } else if (d.contains("iceberg")) {
            return "Iceberg Integration";
        }
        return "Flow Pipeline";
    }

    public static String getBestPracticesGuide() {
        return """

                ================================================================================
                                     NiFi Flow Building - Best Practices
                ================================================================================

                PROCESS GROUP ORGANIZATION
                --------------------------------------------------------------------------------

                DO: Always create flows inside process groups
                   - Keeps canvas organized
                   - Easier to manage and understand
                   - Supports modularity and reusability
                   - Enables parameter contexts per group

                DON'T: Build directly on root canvas
                   - Gets messy quickly
                   - Hard to manage multiple flows
                   - No logical organization

                Example:
                  Root Canvas
                  |- Process Group: "Data Ingestion"
                  |   |- FetchS3
                  |   |- ParseCSV
                  |   +- ValidateData
                  |- Process Group: "Transformation"
                  |   |- ConvertRecord
                  |   +- TransformData
                  +- Process Group: "Output"
                      +- PutDatabaseRecord

                NAMING CONVENTIONS
                --------------------------------------------------------------------------------

                Process Groups:
                  GOOD: "Data Ingestion" - Descriptive, clear purpose
                  GOOD: "ETL Pipeline" - Well-known pattern
                  GOOD: "Kafka to S3" - Clear data flow
                  BAD:  "Group1" - Generic, not descriptive
                  BAD:  "test" - Not production-appropriate

                Processors:
                  GOOD: "Fetch Customer Data from S3" - Specific purpose
                  GOOD: "Parse CSV Records" - Clear action
                  BAD:  "Processor1" - Generic
                  BAD:  "test" - Not descriptive

                FLOW LIFECYCLE
                --------------------------------------------------------------------------------

                Correct order for building flows:

                1. Create Process Group
                   create_process_group(root_id, "Data Ingestion Pipeline")

                2. Create Controller Services (if needed)
                   create_controller_service(pg_id, "DBCPConnectionPool", "MySQL Connection")

                3. Enable Controller Services
                   enable_controller_service(service_id, version)

                4. Create Processors
                   create_processor(pg_id, "org.apache.nifi.processors...", "Processor Name")

                5. Configure Processors
                   update_processor_config(processor_id, version, properties={...})

                6. Create Connections
                   create_connection(pg_id, source_id, dest_id, ["success"])

                7. Start Processors
                   start_all_processors_in_group(pg_id)  # Or start individually

                CONTROLLER SERVICES
                --------------------------------------------------------------------------------

                DO: Create services at appropriate scope
                   - Process group level for shared resources
                   - Enable before starting processors

                DON'T: Create duplicate services
                   - One DBCPConnectionPool per database
                   - Reuse services across processors

                CONNECTIONS
                --------------------------------------------------------------------------------

                DO: Handle all relationships
                   - success -> next processor
                   - failure -> log and route
                   - retry -> loop back or DLQ

                DON'T: Leave unhandled relationships
                   - Auto-terminates by default
                   - May lose data unexpectedly

                PARAMETERS
                --------------------------------------------------------------------------------

                DO: Use parameter contexts for environment-specific config
                   - Database connection strings
                   - API endpoints
                   - File paths
                   - Credentials (mark as sensitive)

                Example:
                  1. Create context: create_parameter_context("Production DB", [...])
                  2. Apply to group: apply_parameter_context_to_process_group(pg_id, context_id)
                  3. Reference in processors: #{db.host}, #{db.password}

                STARTING FLOWS
                --------------------------------------------------------------------------------

                Correct startup sequence:

                1. Enable all controller services first
                   enable_all_controller_services_in_group(pg_id)

                2. Start processors
                   start_all_processors_in_group(pg_id)  # Bulk operation (fast!)

                3. Monitor health
                   get_flow_health_status(pg_id)

                DON'T: Start processors before enabling services
                   - Processors will fail validation
                   - Must stop, enable services, then restart

                SAFETY
                --------------------------------------------------------------------------------

                DO: Test in read-only mode first
                   - Keep write operations disabled while exploring
                   - Enable write operations only when actually building

                DO: Use bulk operations
                   - stop_all_processors_in_group() before changes
                   - start_all_processors_in_group() after changes

                DO: Check health regularly
                   - get_flow_health_status(pg_id)
                   - Monitor for errors and backpressure
                """;
    }

    /** Mirrors NiFiBestPractices.get_recommended_workflow_for_request(). */
    public static String getRecommendedWorkflowForRequest(final String userRequest) {
        final String pgName = suggestProcessGroupName(userRequest);
        final String truncatedRequest = userRequest.length() > 50 ? userRequest.substring(0, 50) + "..." : userRequest;

        return """

                ================================================================================
                Recommended Workflow for: %s
                ================================================================================

                STEP-BY-STEP WORKFLOW:
                --------------------------------------------------------------------------------

                1) CREATE PROCESS GROUP (Recommended)

                    Why: Keeps your flow organized and manageable
                    Command: create_process_group(root_id, "%s")

                    This creates a dedicated container for your flow.

                2) CREATE CONTROLLER SERVICES (If needed)

                    For database flows:
                    - DBCPConnectionPool (for JDBC connections)
                    - CSVReader / JsonRecordSetWriter (for record processing)

                    Command: create_controller_service(pg_id, service_type, "Service Name")

                3) ENABLE CONTROLLER SERVICES

                    Services must be enabled before processors can use them.
                    Command: enable_all_controller_services_in_group(pg_id)

                4) BUILD YOUR FLOW

                    - Create processors: create_processor(pg_id, processor_type, name)
                    - Configure processors: update_processor_config(processor_id, version, config)
                    - Connect processors: create_connection(pg_id, source_id, dest_id, relationships)

                5) START YOUR FLOW

                    Bulk start all processors at once (fast!):
                    Command: start_all_processors_in_group(pg_id)

                6) MONITOR HEALTH

                    Check if everything is running correctly:
                    Command: get_flow_health_status(pg_id)

                TIPS:
                --------------------------------------------------------------------------------

                - Use descriptive names for components
                - Handle all processor relationships (success, failure, etc.)
                - Test with small data volumes first
                - Use parameter contexts for environment-specific config
                - Monitor for errors with get_flow_health_status()
                """.formatted(truncatedRequest, pgName);
    }
}
