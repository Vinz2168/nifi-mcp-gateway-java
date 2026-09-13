package io.vlombardo.nifi.mcp.gateway.flowguide;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Guides users through building flows by gathering requirements. Ported 1:1 from the Python
 * {@code FlowBuilderGuide} / {@code analyze_flow_request} in
 * {@code ../NiFi-MCP-Server-cloudera/src/nifi_mcp_server/flow_builder.py}, keyword lists and
 * matching order included.
 */
public final class FlowBuilderGuide {

    private FlowBuilderGuide() {
    }

    private static final List<String> DATABASE_SRC = List.of(
            "mysql", "postgres", "postgresql", "oracle", "sqlserver", "mariadb", "mssql", "database", "db", "sql");
    private static final List<String> FILE_SRC = List.of("file", "files", "csv", "json", "xml", "avro", "parquet");
    private static final List<String> CLOUD_SRC = List.of("s3", "azure blob", "gcs", "google cloud storage", "object storage", "bucket");
    private static final List<String> STREAMING_SRC = List.of("kafka", "pulsar", "kinesis", "stream", "event");
    private static final List<String> FTP_SRC = List.of("ftp", "sftp", "ssh");
    private static final List<String> API_SRC = List.of("api", "rest", "http", "endpoint");
    private static final List<String> LOG_SRC = List.of("log", "logs", "logging", "syslog");
    private static final List<String> TRANSFORM_KEYWORDS = List.of("transform", "convert", "etl", "clean", "enrich", "validate");
    private static final List<String> SYNC_KEYWORDS = List.of("sync", "replicate", "migrate", "copy", "move");
    private static final List<String> WATCH_KEYWORDS = List.of("watch", "monitor", "poll");
    private static final List<String> AGGREGATE_KEYWORDS = List.of("aggregate", "collect", "gather", "centralize");

    private static boolean any(final String text, final List<String> words) {
        return words.stream().anyMatch(text::contains);
    }

    /**
     * Analyze a user request and identify a matching flow pattern using generic keyword
     * detection. Order matters here (most specific first) - mirrors the Python implementation
     * exactly, including its quirks (e.g. transform keywords are checked before REST API ones).
     */
    public static FlowTemplate identifyPattern(final String userRequest) {
        final String r = userRequest.toLowerCase();

        final boolean databaseDest = any(r, DATABASE_SRC);
        final boolean fileDest = any(r, FILE_SRC);

        if (r.contains("iceberg") && any(r, DATABASE_SRC)) {
            return FlowPatternLibrary.getTemplate("sql_server_to_iceberg");
        }
        if (any(r, STREAMING_SRC) && databaseDest) {
            return FlowPatternLibrary.getTemplate("streaming_to_database");
        }
        if (r.contains("kafka") && r.contains("s3")) {
            return FlowPatternLibrary.getTemplate("kafka_to_s3");
        }
        if (any(r, CLOUD_SRC) && databaseDest) {
            return FlowPatternLibrary.getTemplate("object_storage_to_database");
        }
        if (any(r, FTP_SRC)) {
            return FlowPatternLibrary.getTemplate("ftp_to_processing");
        }
        if (any(r, LOG_SRC) && any(r, AGGREGATE_KEYWORDS)) {
            return FlowPatternLibrary.getTemplate("log_aggregation");
        }
        if (databaseDest && any(r, SYNC_KEYWORDS)) {
            final long dbCount = DATABASE_SRC.stream().filter(r::contains).count();
            if (dbCount >= 2 || r.contains("to")) {
                return FlowPatternLibrary.getTemplate("database_to_database");
            }
        }
        if (any(r, FILE_SRC) && databaseDest && any(r, List.of("load", "import", "ingest", "insert", "to"))) {
            return FlowPatternLibrary.getTemplate("files_to_database");
        }
        if (databaseDest && fileDest && any(r, List.of("export", "extract", "dump", "copy", "save"))) {
            return FlowPatternLibrary.getTemplate("database_to_files");
        }
        if (any(r, TRANSFORM_KEYWORDS)) {
            return FlowPatternLibrary.getTemplate("data_transformation");
        }
        if (any(r, API_SRC) && databaseDest) {
            return FlowPatternLibrary.getTemplate("rest_api_to_database");
        }
        if (any(r, WATCH_KEYWORDS) && any(r, List.of("file", "directory", "folder"))) {
            return FlowPatternLibrary.getTemplate("file_watcher");
        }
        return null;
    }

    /** Mirrors FlowBuilderGuide.format_requirements_for_user(). */
    public static String formatRequirementsForUser(final FlowTemplate template) {
        final StringBuilder msg = new StringBuilder();
        msg.append("To build a **").append(template.name()).append("** flow, I need the following information:\n\n");
        msg.append(template.description()).append("\n\n");

        final List<FlowRequirement> required = template.requirements().stream().filter(FlowRequirement::required).toList();
        final List<FlowRequirement> optional = template.requirements().stream().filter(r -> !r.required()).toList();

        if (!required.isEmpty()) {
            msg.append("**Required Information:**\n");
            for (final FlowRequirement req : required) {
                appendRequirement(msg, req);
            }
            msg.append('\n');
        }
        if (!optional.isEmpty()) {
            msg.append("**Optional Information:**\n");
            for (final FlowRequirement req : optional) {
                appendRequirement(msg, req);
            }
            msg.append('\n');
        }
        msg.append("Please provide these details and I'll build the flow for you!");
        return msg.toString();
    }

    private static void appendRequirement(final StringBuilder msg, final FlowRequirement req) {
        final String title = java.util.Arrays.stream(req.name().split("_"))
                .map(w -> w.isEmpty() ? w : Character.toUpperCase(w.charAt(0)) + w.substring(1))
                .collect(Collectors.joining(" "));
        msg.append("- **").append(title).append("**: ").append(req.description()).append('\n');
        if (req.example() != null) {
            msg.append("  Example: `").append(req.example()).append("`\n");
        }
        if (req.defaultValue() != null) {
            msg.append("  Default: `").append(req.defaultValue()).append("`\n");
        }
    }

    /** Mirrors the top-level analyze_flow_request() convenience function. */
    public static Map<String, Object> analyzeFlowRequest(final String userRequest) {
        final FlowTemplate template = identifyPattern(userRequest);
        final Map<String, Object> result = new LinkedHashMap<>();
        if (template != null) {
            result.put("pattern_found", true);
            result.put("template_name", template.name());
            result.put("template_description", template.description());
            result.put("requirements_prompt", formatRequirementsForUser(template));
            result.put("required_processors", template.processorTypes());
            result.put("requirement_count", template.requirements().stream().filter(FlowRequirement::required).count());
        } else {
            final List<Map<String, String>> available = FlowPatternLibrary.listAvailableTemplates();
            result.put("pattern_found", false);
            result.put("template_name", null);
            result.put("available_templates", available);
            result.put("message", "I couldn't identify a specific pattern. Available templates: "
                    + available.stream().map(t -> t.get("name")).collect(Collectors.joining(", ")));
        }
        return result;
    }
}
