package io.vlombardo.nifi.mcp.gateway.flowguide;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static io.vlombardo.nifi.mcp.gateway.flowguide.FlowRequirement.of;
import static io.vlombardo.nifi.mcp.gateway.flowguide.FlowRequirement.optional;
import static io.vlombardo.nifi.mcp.gateway.flowguide.FlowRequirement.withDefault;

/**
 * Library of common NiFi flow patterns with their requirements. Ported 1:1 (data, structure and
 * pattern-key aliases included) from the Python {@code FlowPatternLibrary} in
 * {@code ../NiFi-MCP-Server-cloudera/src/nifi_mcp_server/flow_builder.py}.
 */
public final class FlowPatternLibrary {

    private FlowPatternLibrary() {
    }

    public static FlowTemplate sqlServerToIceberg() {
        return new FlowTemplate(
                "SQL Server to Iceberg",
                "Extract data from SQL Server and write to Iceberg tables",
                List.of(
                        of("sql_server_host", "SQL Server hostname or IP address", "sqlserver.example.com"),
                        withDefault("sql_server_port", "SQL Server port", "1433", "1433"),
                        of("sql_server_database", "Database name to query", "ProductionDB"),
                        of("sql_server_username", "SQL Server username", "nifi_user"),
                        of("sql_server_password", "SQL Server password (will be stored as sensitive property)", "********"),
                        optional("sql_query", "SQL query to extract data", "SELECT * FROM customers WHERE updated_date > ?"),
                        optional("sql_table", "Table name (if not using custom query)", "customers"),
                        of("iceberg_catalog_uri", "Iceberg catalog URI", "thrift://iceberg-catalog:9083"),
                        of("iceberg_warehouse_path", "Iceberg warehouse path (S3 or HDFS)", "s3://my-bucket/warehouse"),
                        of("iceberg_table_name", "Target Iceberg table name", "default.customers"),
                        withDefault("schedule_interval", "How often to run the flow", "1 hour", "5 min, 1 hour, 1 day"),
                        withDefault("batch_size", "Number of records per batch", "10000", "1000, 10000, 100000")
                ),
                List.of(
                        "org.apache.nifi.processors.standard.GenerateTableFetch",
                        "org.apache.nifi.processors.standard.ExecuteSQLRecord",
                        "org.apache.nifi.dbcp.DBCPConnectionPool",
                        "org.apache.nifi.serialization.JsonRecordSetWriter",
                        "org.apache.nifi.serialization.AvroReader",
                        "org.apache.nifi.processors.iceberg.PutIceberg"
                )
        );
    }

    public static FlowTemplate kafkaToS3() {
        return new FlowTemplate(
                "Kafka to S3",
                "Consume from Kafka and write to S3 with optional transformations",
                List.of(
                        of("kafka_brokers", "Kafka broker addresses (comma-separated)", "broker1:9092,broker2:9092"),
                        of("kafka_topic", "Kafka topic to consume from", "events"),
                        of("kafka_consumer_group", "Consumer group ID", "nifi-s3-consumer"),
                        of("s3_bucket", "S3 bucket name", "my-data-lake"),
                        of("s3_prefix", "S3 key prefix/path", "raw/events/"),
                        withDefault("file_format", "Output file format", "parquet", "parquet, json, avro")
                ),
                List.of(
                        "org.apache.nifi.processors.kafka.pubsub.ConsumeKafka_2_6",
                        "org.apache.nifi.processors.aws.s3.PutS3Object"
                )
        );
    }

    public static FlowTemplate restApiToDatabase() {
        return new FlowTemplate(
                "REST API to Database",
                "Fetch data from REST API and load into database",
                List.of(
                        of("api_url", "REST API endpoint URL", "https://api.example.com/v1/data"),
                        withDefault("api_auth_type", "Authentication type", "none", "none, bearer, basic"),
                        optional("api_token", "API token/key (if auth required)", "Bearer xyz123..."),
                        of("db_host", "Database hostname", "postgres.example.com"),
                        of("db_port", "Database port", "5432"),
                        of("db_name", "Database name", "analytics"),
                        of("db_table", "Target table name", "api_data")
                ),
                List.of(
                        "org.apache.nifi.processors.standard.InvokeHTTP",
                        "org.apache.nifi.processors.standard.ConvertRecord",
                        "org.apache.nifi.processors.standard.PutDatabaseRecord"
                )
        );
    }

    public static FlowTemplate fileWatcherToProcessing() {
        return new FlowTemplate(
                "File Watcher to Processing",
                "Monitor directory for files and process them",
                List.of(
                        of("source_directory", "Directory to monitor for files", "/data/incoming"),
                        withDefault("file_pattern", "File pattern to match", ".*\\.csv", ".*\\.csv, .*\\.json, data-.*\\.txt"),
                        of("target_directory", "Directory to write processed files", "/data/processed"),
                        optional("archive_directory", "Directory to archive original files", "/data/archive")
                ),
                List.of(
                        "org.apache.nifi.processors.standard.GetFile",
                        "org.apache.nifi.processors.standard.UpdateAttribute",
                        "org.apache.nifi.processors.standard.PutFile"
                )
        );
    }

    public static FlowTemplate databaseToFiles() {
        return new FlowTemplate(
                "Database to Files",
                """
                Extract data from any database and write to files (JSON, Avro, CSV, etc.).

                Supports: MySQL, PostgreSQL, Oracle, SQL Server, MariaDB, etc.

                RECOMMENDED APPROACH:
                1. For CDC/real-time: Check if NiFi has a CDC processor for your database
                   - MySQL: CaptureChangeMySQL (no JDBC driver needed!)
                   - MongoDB: CaptureChangeMongoDB
                   - SQL Server: CDC via Debezium connectors
                2. For full exports: Use this JDBC-based approach

                JDBC Driver Required: Your NiFi administrator must install the appropriate
                JDBC driver on the NiFi server(s). Contact them if you encounter ClassNotFoundException errors.
                """,
                List.of(
                        of("database_type", "Type of database (mysql, postgresql, oracle, sqlserver, etc.)", "mysql"),
                        of("host", "Database hostname or IP address", "db.example.com"),
                        of("port", "Database port", "3306 (MySQL), 5432 (PostgreSQL), 1433 (SQL Server)"),
                        of("database_name", "Database name to query", "mydb"),
                        of("username", "Database username", "nifi_user"),
                        of("password", "Database password", "********"),
                        optional("tables_or_query", "Comma-separated table names OR custom SQL query",
                                "customers,orders OR SELECT * FROM customers WHERE updated > NOW() - INTERVAL 1 DAY"),
                        withDefault("output_format", "Output format (json, avro, csv, parquet)", "json", "json"),
                        withDefault("output_directory", "Directory to write files", "/tmp", "/tmp")
                ),
                List.of(
                        "org.apache.nifi.dbcp.DBCPConnectionPool",
                        "org.apache.nifi.processors.standard.QueryDatabaseTable",
                        "org.apache.nifi.processors.standard.ConvertRecord",
                        "org.apache.nifi.processors.standard.UpdateAttribute",
                        "org.apache.nifi.processors.standard.PutFile"
                )
        );
    }

    public static FlowTemplate filesToDatabase() {
        return new FlowTemplate(
                "Files to Database",
                """
                Ingest files (CSV, JSON, Avro, Parquet, XML) and write to any database.

                Supports: MySQL, PostgreSQL, Oracle, SQL Server, MariaDB, etc.
                Common use cases: Data lake to database, file uploads to DB, ETL pipelines

                JDBC Driver Required: Your NiFi administrator must install the JDBC driver for your target database.
                """,
                List.of(
                        of("source_directory", "Directory containing files to ingest", "/data/input"),
                        withDefault("file_pattern", "Pattern to match files (regex or glob)", "*", "*.csv or *.json"),
                        of("input_format", "Input file format (csv, json, avro, parquet, xml)", "csv"),
                        of("database_type", "Type of target database", "postgresql"),
                        of("host", "Database hostname", "db.example.com"),
                        of("port", "Database port", "5432"),
                        of("database_name", "Target database name", "warehouse"),
                        of("table_name", "Target table name", "staging_data"),
                        of("username", "Database username", "etl_user"),
                        of("password", "Database password", "********"),
                        withDefault("insert_mode", "INSERT or UPSERT (update if exists)", "INSERT", "INSERT")
                ),
                List.of(
                        "org.apache.nifi.processors.standard.ListFile",
                        "org.apache.nifi.processors.standard.FetchFile",
                        "org.apache.nifi.processors.standard.ConvertRecord",
                        "org.apache.nifi.processors.standard.PutDatabaseRecord",
                        "org.apache.nifi.dbcp.DBCPConnectionPool"
                )
        );
    }

    public static FlowTemplate objectStorageToDatabase() {
        return new FlowTemplate(
                "Object Storage to Database",
                """
                Ingest files from cloud storage (S3, Azure Blob, GCS) and load to database.

                Common use cases: Data lake to warehouse, cloud ETL, analytics pipelines
                """,
                List.of(
                        of("cloud_provider", "Cloud provider (aws, azure, gcp)", "aws"),
                        of("bucket_or_container", "S3 bucket / Azure container / GCS bucket name", "my-data-lake"),
                        optional("path_prefix", "Path prefix or folder to scan", "data/raw/"),
                        withDefault("file_pattern", "Pattern to match files", "*", "*.parquet"),
                        of("credentials_type", "How to authenticate (access_key, iam_role, managed_identity, service_account)", "access_key"),
                        of("database_type", "Target database type", "postgresql"),
                        of("database_connection_string", "JDBC connection string", "jdbc:postgresql://host:5432/dbname"),
                        of("table_name", "Target table name", "analytics_data")
                ),
                List.of(
                        "org.apache.nifi.processors.aws.s3.ListS3",
                        "org.apache.nifi.processors.aws.s3.FetchS3Object",
                        "org.apache.nifi.processors.standard.ConvertRecord",
                        "org.apache.nifi.processors.standard.PutDatabaseRecord"
                )
        );
    }

    public static FlowTemplate databaseToDatabase() {
        return new FlowTemplate(
                "Database to Database",
                """
                Replicate or synchronize data between databases.

                Common use cases: Database migration, cross-database ETL, data warehouse loading
                Supports: Any JDBC-compatible databases (MySQL to PostgreSQL, Oracle to SQL Server, etc.)
                """,
                List.of(
                        of("source_database_type", "Source database type", "mysql"),
                        of("source_host", "Source database host", "source-db.example.com"),
                        of("source_port", "Source database port", "3306"),
                        of("source_database", "Source database name", "production"),
                        of("source_username", "Source database username", "readonly_user"),
                        of("source_password", "Source database password", "********"),
                        of("target_database_type", "Target database type", "postgresql"),
                        of("target_host", "Target database host", "target-db.example.com"),
                        of("target_port", "Target database port", "5432"),
                        of("target_database", "Target database name", "warehouse"),
                        of("target_username", "Target database username", "write_user"),
                        of("target_password", "Target database password", "********"),
                        withDefault("sync_mode", "full (one-time copy) or incremental (ongoing sync)", "incremental", "incremental"),
                        of("tables", "Comma-separated list of tables to sync", "users,orders,products")
                ),
                List.of(
                        "org.apache.nifi.dbcp.DBCPConnectionPool",
                        "org.apache.nifi.processors.standard.QueryDatabaseTable",
                        "org.apache.nifi.processors.standard.ConvertRecord",
                        "org.apache.nifi.processors.standard.PutDatabaseRecord"
                )
        );
    }

    public static FlowTemplate streamingToDatabase() {
        return new FlowTemplate(
                "Streaming to Database",
                """
                Consume streaming data from Kafka/Pulsar and load to database in real-time.

                Common use cases: Event processing, real-time analytics, stream-to-warehouse
                """,
                List.of(
                        of("streaming_platform", "Streaming platform (kafka, pulsar)", "kafka"),
                        of("brokers", "Comma-separated list of broker addresses", "broker1:9092,broker2:9092"),
                        of("topic", "Topic name to consume", "events"),
                        withDefault("consumer_group", "Consumer group ID", "nifi-consumer", "nifi-consumer-group"),
                        withDefault("message_format", "Message format (json, avro, protobuf, csv)", "json", "json"),
                        of("database_type", "Target database type", "postgresql"),
                        of("database_connection_string", "JDBC connection string", "jdbc:postgresql://host:5432/events_db"),
                        of("table_name", "Target table name", "events"),
                        withDefault("batch_size", "Number of records to batch before insert", "1000", "1000")
                ),
                List.of(
                        "org.apache.nifi.processors.kafka.pubsub.ConsumeKafka",
                        "org.apache.nifi.processors.standard.ConvertRecord",
                        "org.apache.nifi.processors.standard.PutDatabaseRecord",
                        "org.apache.nifi.dbcp.DBCPConnectionPool"
                )
        );
    }

    public static FlowTemplate ftpToProcessing() {
        return new FlowTemplate(
                "FTP/SFTP to Processing",
                """
                Monitor FTP/SFTP servers for new files and process them.

                Common use cases: Partner data exchange, legacy system integration, B2B file transfers
                """,
                List.of(
                        of("protocol", "Protocol (ftp or sftp)", "sftp"),
                        of("host", "FTP/SFTP server hostname", "ftp.partner.com"),
                        withDefault("port", "Port number", "22", "22 (SFTP), 21 (FTP)"),
                        of("username", "FTP/SFTP username", "transfer_user"),
                        optional("password", "Password or leave blank for key-based auth", "********"),
                        of("remote_path", "Remote directory path to monitor", "/incoming/data"),
                        withDefault("file_pattern", "Pattern to match files", "*", "*.csv"),
                        withDefault("polling_interval", "How often to check for new files", "5 min", "5 min"),
                        of("destination_type", "Where to send processed files (local, s3, database)", "local")
                ),
                List.of(
                        "org.apache.nifi.processors.standard.ListSFTP",
                        "org.apache.nifi.processors.standard.FetchSFTP",
                        "org.apache.nifi.processors.standard.UnpackContent",
                        "org.apache.nifi.processors.standard.ConvertRecord",
                        "org.apache.nifi.processors.standard.PutFile"
                )
        );
    }

    public static FlowTemplate dataTransformation() {
        return new FlowTemplate(
                "Data Transformation",
                """
                Transform data from one format to another with validation and enrichment.

                Common use cases: ETL, data cleansing, format conversion, schema evolution
                Supports: JSON, CSV, Avro, Parquet, XML
                """,
                List.of(
                        of("source_type", "Where data comes from (file, database, api, kafka)", "file"),
                        of("source_format", "Input data format (csv, json, avro, xml, parquet)", "csv"),
                        of("target_format", "Output data format (csv, json, avro, xml, parquet)", "parquet"),
                        optional("transformations", "Transformations needed (filter, enrich, aggregate, pivot, etc.)", "filter invalid records, add timestamp"),
                        of("destination_type", "Where to send results (file, database, s3, kafka)", "s3"),
                        withDefault("error_handling", "How to handle bad records (skip, route_to_dead_letter, fail)", "route_to_dead_letter", "route_to_dead_letter")
                ),
                List.of(
                        "org.apache.nifi.processors.standard.ConvertRecord",
                        "org.apache.nifi.processors.standard.QueryRecord",
                        "org.apache.nifi.processors.standard.UpdateRecord",
                        "org.apache.nifi.processors.standard.ValidateRecord",
                        "org.apache.nifi.processors.standard.RouteOnAttribute"
                )
        );
    }

    public static FlowTemplate logAggregation() {
        return new FlowTemplate(
                "Log Aggregation",
                """
                Collect logs from multiple sources and aggregate to central location.

                Common use cases: Application logging, security logs, audit trails, observability
                """,
                List.of(
                        of("log_source_type", "Log source (file, syslog, http, kafka)", "file"),
                        of("log_locations", "Comma-separated log file paths or endpoints", "/var/log/app/*.log, /var/log/nginx/*.log"),
                        withDefault("log_format", "Log format (json, syslog, apache, custom)", "json", "json"),
                        withDefault("parse_logs", "Parse logs or keep as raw text (yes/no)", "yes", "yes"),
                        of("destination_type", "Where to send logs (elasticsearch, s3, kafka, splunk)", "elasticsearch"),
                        withDefault("retention_days", "How long to retain logs", "30", "30"),
                        withDefault("add_metadata", "Add hostname, app name, environment tags (yes/no)", "yes", "yes")
                ),
                List.of(
                        "org.apache.nifi.processors.standard.TailFile",
                        "org.apache.nifi.processors.standard.ExtractText",
                        "org.apache.nifi.processors.standard.UpdateAttribute",
                        "org.apache.nifi.processors.standard.MergeContent",
                        "org.apache.nifi.processors.elasticsearch.PutElasticsearch"
                )
        );
    }

    private static final Map<String, Supplier<FlowTemplate>> PATTERNS = buildPatternMap();

    private static Map<String, Supplier<FlowTemplate>> buildPatternMap() {
        final Map<String, Supplier<FlowTemplate>> patterns = new LinkedHashMap<>();
        patterns.put("database_to_files", FlowPatternLibrary::databaseToFiles);
        patterns.put("db_to_files", FlowPatternLibrary::databaseToFiles);
        patterns.put("database_export", FlowPatternLibrary::databaseToFiles);
        patterns.put("files_to_database", FlowPatternLibrary::filesToDatabase);
        patterns.put("file_to_db", FlowPatternLibrary::filesToDatabase);
        patterns.put("database_to_database", FlowPatternLibrary::databaseToDatabase);
        patterns.put("db_to_db", FlowPatternLibrary::databaseToDatabase);
        patterns.put("database_replication", FlowPatternLibrary::databaseToDatabase);
        patterns.put("database_sync", FlowPatternLibrary::databaseToDatabase);
        patterns.put("object_storage_to_database", FlowPatternLibrary::objectStorageToDatabase);
        patterns.put("s3_to_database", FlowPatternLibrary::objectStorageToDatabase);
        patterns.put("azure_to_database", FlowPatternLibrary::objectStorageToDatabase);
        patterns.put("gcs_to_database", FlowPatternLibrary::objectStorageToDatabase);
        patterns.put("streaming_to_database", FlowPatternLibrary::streamingToDatabase);
        patterns.put("kafka_to_database", FlowPatternLibrary::streamingToDatabase);
        patterns.put("kafka_to_db", FlowPatternLibrary::streamingToDatabase);
        patterns.put("kafka_to_s3", FlowPatternLibrary::kafkaToS3);
        patterns.put("kafka_s3", FlowPatternLibrary::kafkaToS3);
        patterns.put("ftp_to_processing", FlowPatternLibrary::ftpToProcessing);
        patterns.put("sftp_to_processing", FlowPatternLibrary::ftpToProcessing);
        patterns.put("ftp", FlowPatternLibrary::ftpToProcessing);
        patterns.put("data_transformation", FlowPatternLibrary::dataTransformation);
        patterns.put("transform", FlowPatternLibrary::dataTransformation);
        patterns.put("etl", FlowPatternLibrary::dataTransformation);
        patterns.put("log_aggregation", FlowPatternLibrary::logAggregation);
        patterns.put("logs", FlowPatternLibrary::logAggregation);
        patterns.put("log_collection", FlowPatternLibrary::logAggregation);
        patterns.put("sql_server_to_iceberg", FlowPatternLibrary::sqlServerToIceberg);
        patterns.put("sql_to_iceberg", FlowPatternLibrary::sqlServerToIceberg);
        patterns.put("database_to_iceberg", FlowPatternLibrary::sqlServerToIceberg);
        patterns.put("rest_api_to_database", FlowPatternLibrary::restApiToDatabase);
        patterns.put("api_to_db", FlowPatternLibrary::restApiToDatabase);
        patterns.put("file_watcher", FlowPatternLibrary::fileWatcherToProcessing);
        patterns.put("file_monitoring", FlowPatternLibrary::fileWatcherToProcessing);
        return patterns;
    }

    /** Mirrors FlowPatternLibrary.get_template(): exact key match first, then fuzzy substring match. */
    public static FlowTemplate getTemplate(final String patternName) {
        final String key = patternName.toLowerCase().replace(" ", "_").replace("-", "_");
        final Supplier<FlowTemplate> exact = PATTERNS.get(key);
        if (exact != null) {
            return exact.get();
        }
        for (final Map.Entry<String, Supplier<FlowTemplate>> entry : PATTERNS.entrySet()) {
            if (entry.getKey().contains(key) || key.contains(entry.getKey())) {
                return entry.getValue().get();
            }
        }
        return null;
    }

    public static List<Map<String, String>> listAvailableTemplates() {
        return List.of(
                Map.of("name", "Database to Files", "key", "database_to_files"),
                Map.of("name", "Files to Database", "key", "files_to_database"),
                Map.of("name", "Database to Database", "key", "database_to_database"),
                Map.of("name", "Database to Iceberg", "key", "sql_server_to_iceberg"),
                Map.of("name", "Object Storage to Database (S3/Azure/GCS)", "key", "object_storage_to_database"),
                Map.of("name", "Kafka to S3", "key", "kafka_to_s3"),
                Map.of("name", "Streaming to Database (Kafka/Pulsar)", "key", "streaming_to_database"),
                Map.of("name", "FTP/SFTP to Processing", "key", "ftp_to_processing"),
                Map.of("name", "File Watcher to Processing", "key", "file_watcher"),
                Map.of("name", "REST API to Database", "key", "rest_api_to_database"),
                Map.of("name", "Data Transformation (ETL)", "key", "data_transformation"),
                Map.of("name", "Log Aggregation", "key", "log_aggregation")
        );
    }
}
