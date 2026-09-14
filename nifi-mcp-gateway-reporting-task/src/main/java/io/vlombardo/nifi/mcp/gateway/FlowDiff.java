package io.vlombardo.nifi.mcp.gateway;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Structural diff for NiFi versioned flow definition JSON (the same shape {@code download}/
 * {@code upload}/{@code flow-contents} exchange, and what {@code export_flow_definition} returns).
 * Compares two flow documents' {@code flowContents} trees while ignoring layout noise (positions,
 * style, etc.), matching components by {@code identifier} when present on both sides, else by a
 * stable structural key (type + name, or connection endpoints + relationships) - so a flow
 * re-imported into a fresh process group (new identifiers throughout) still diffs sensibly against
 * its own export.
 *
 * <p>Ported 1:1 in spirit (algorithm and output shape) from the Python {@code flow_diff.py} in
 * {@code ../NiFiMCP} (ms82119/NiFiMCP), adapted to operate on Jackson {@link JsonNode} directly
 * instead of Python dicts. Pure function: no NiFi API calls, no filesystem access - both documents
 * are passed in directly (typically one from {@code export_flow_definition} and one the caller
 * already has, e.g. from a prior export saved in git).
 */
public final class FlowDiff {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static final Set<String> DEFAULT_IGNORE_KEYS = Set.of(
            "position", "instanceIdentifier", "propertyDescriptors", "style", "bends", "labelIndex", "zIndex");

    /** Collections nested under a VersionedProcessGroup, excluding processGroups (handled separately, recursively). */
    private static final List<String> CHILD_COLLECTIONS = List.of(
            "processors", "controllerServices", "inputPorts", "outputPorts", "funnels", "labels",
            "connections", "remoteProcessGroups");

    private static final List<String> ALL_CHILD_COLLECTIONS_INCLUDING_PG;
    static {
        final List<String> all = new ArrayList<>(CHILD_COLLECTIONS);
        all.add("processGroups");
        ALL_CHILD_COLLECTIONS_INCLUDING_PG = List.copyOf(all);
    }

    private FlowDiff() {
    }

    /**
     * Diffs two flow documents (as returned by {@code export_flow_definition}, or loaded from a
     * file the caller already has). {@code maxChanges} caps the number of change entries returned
     * (the summary counts still reflect everything found up to that cap).
     */
    public static Map<String, Object> diff(final JsonNode leftDoc, final JsonNode rightDoc,
                                            final Set<String> ignoreKeys, final int maxChanges) {
        final Set<String> ignore = ignoreKeys == null ? DEFAULT_IGNORE_KEYS : ignoreKeys;
        final JsonNode leftRoot = asFlowRoot(leftDoc);
        final JsonNode rightRoot = asFlowRoot(rightDoc);
        final String rootName = firstNonBlank(leftRoot.path("name").asText(null), rightRoot.path("name").asText(null), "flowContents");

        final List<Map<String, Object>> changes = new ArrayList<>();
        final List<String> warnings = new ArrayList<>();
        diffProcessGroup(leftRoot, rightRoot, rootName, ignore, changes, warnings, maxChanges);

        // Top-level snapshot metadata (external services / parameter contexts) - high-level only.
        for (final String topKey : List.of("externalControllerServices", "parameterContexts", "parameterProviders")) {
            final JsonNode lv = leftDoc.isObject() ? leftDoc.get(topKey) : null;
            final JsonNode rv = rightDoc.isObject() ? rightDoc.get(topKey) : null;
            if (lv == null && rv == null) {
                continue;
            }
            final JsonNode ln = normalize(lv == null ? MAPPER.createObjectNode() : lv, ignore);
            final JsonNode rn = normalize(rv == null ? MAPPER.createObjectNode() : rv, ignore);
            if (!ln.equals(rn) && changes.size() < maxChanges) {
                final Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("kind", "changed");
                entry.put("component_type", "snapshot");
                entry.put("path", topKey);
                entry.put("name", topKey);
                entry.put("fields", List.of(topKey));
                entry.put("before_keys", sortedFieldNames(ln));
                entry.put("after_keys", sortedFieldNames(rn));
                changes.add(entry);
            }
        }

        long added = changes.stream().filter(c -> "added".equals(c.get("kind"))).count();
        long removed = changes.stream().filter(c -> "removed".equals(c.get("kind"))).count();
        long changed = changes.stream().filter(c -> "changed".equals(c.get("kind"))).count();

        final Map<String, Object> result = new LinkedHashMap<>();
        result.put("identical", added == 0 && removed == 0 && changed == 0);
        final Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("added", added);
        summary.put("removed", removed);
        summary.put("changed", changed);
        summary.put("total", added + removed + changed);
        result.put("summary", summary);
        result.put("changes", changes);
        result.put("warnings", warnings);
        result.put("truncated", changes.size() >= maxChanges);
        result.put("max_changes", maxChanges);
        result.put("ignore_keys", new TreeSet<>(ignore));
        result.put("left_root_name", leftRoot.path("name").asText(null));
        result.put("right_root_name", rightRoot.path("name").asText(null));
        return result;
    }

    private static List<String> sortedFieldNames(final JsonNode obj) {
        if (!obj.isObject()) {
            return null;
        }
        final List<String> names = new ArrayList<>();
        obj.fieldNames().forEachRemaining(names::add);
        names.sort(null);
        return names;
    }

    private static String firstNonBlank(final String a, final String b, final String fallback) {
        if (a != null && !a.isBlank()) {
            return a;
        }
        if (b != null && !b.isBlank()) {
            return b;
        }
        return fallback;
    }

    /** Returns the VersionedProcessGroup root ({@code flowContents}) from a download/export document. */
    private static JsonNode asFlowRoot(final JsonNode doc) {
        if (doc == null || !doc.isObject()) {
            throw new IllegalArgumentException("Flow document must be a JSON object");
        }
        final JsonNode flowContents = doc.get("flowContents");
        if (flowContents != null && flowContents.isObject()) {
            return flowContents;
        }
        // Already a VersionedProcessGroup (has processors/processGroups/... or a name)
        for (final String k : ALL_CHILD_COLLECTIONS_INCLUDING_PG) {
            if (doc.has(k)) {
                return doc;
            }
        }
        if (doc.has("name")) {
            return doc;
        }
        throw new IllegalArgumentException("Flow document has no flowContents and does not look like a process group");
    }

    private static String componentTypeLabel(final JsonNode comp) {
        final String ct = comp.path("componentType").asText(null);
        if (ct != null) {
            return ct;
        }
        final String t = comp.path("type").asText(null);
        return t != null ? t : "UNKNOWN";
    }

    /** Structural match key when identifiers diverge (e.g. after re-import into a fresh process group). */
    private static String stableKey(final JsonNode comp, final String collection) {
        if ("connections".equals(collection)) {
            final JsonNode src = comp.path("source");
            final JsonNode dst = comp.path("destination");
            final List<String> rels = new ArrayList<>();
            for (final JsonNode r : comp.path("selectedRelationships")) {
                rels.add(r.asText());
            }
            rels.sort(null);
            return "CONN:" + src.path("name").asText("") + "->" + dst.path("name").asText("") + "[" + String.join(",", rels) + "]";
        }
        final String name = comp.path("name").asText("");
        return componentTypeLabel(comp) + ":" + name;
    }

    /** Recursively strips ignored keys and sorts object keys, for stable equality/comparison. */
    private static JsonNode normalize(final JsonNode value, final Set<String> ignoreKeys) {
        if (value == null || value.isMissingNode() || value.isNull()) {
            return com.fasterxml.jackson.databind.node.NullNode.getInstance();
        }
        if (value.isObject()) {
            final ObjectNode out = MAPPER.createObjectNode();
            final List<String> keys = new ArrayList<>();
            value.fieldNames().forEachRemaining(keys::add);
            keys.sort(null);
            for (final String k : keys) {
                if (ignoreKeys.contains(k)) {
                    continue;
                }
                out.set(k, normalize(value.get(k), ignoreKeys));
            }
            return out;
        }
        if (value.isArray()) {
            final ArrayNode out = MAPPER.createArrayNode();
            for (final JsonNode v : value) {
                out.add(normalize(v, ignoreKeys));
            }
            return out;
        }
        return value;
    }

    private static Map<String, Object> diffEntry(final String path, final JsonNode before, final JsonNode after) {
        final Map<String, Object> m = new LinkedHashMap<>();
        m.put("path", path);
        m.put("before", before);
        m.put("after", after);
        return m;
    }

    /** Leaf-level field changes between two normalized structures. */
    private static List<Map<String, Object>> fieldDiffs(final JsonNode before, final JsonNode after, final String prefix) {
        final List<Map<String, Object>> changes = new ArrayList<>();
        final boolean bothObj = before.isObject() && after.isObject();
        final boolean bothArr = before.isArray() && after.isArray();
        if (bothObj) {
            final Set<String> keys = new TreeSet<>();
            before.fieldNames().forEachRemaining(keys::add);
            after.fieldNames().forEachRemaining(keys::add);
            for (final String key : keys) {
                final String path = prefix.isEmpty() ? key : prefix + "." + key;
                final boolean inBefore = before.has(key);
                final boolean inAfter = after.has(key);
                if (!inBefore) {
                    changes.add(diffEntry(path, null, after.get(key)));
                } else if (!inAfter) {
                    changes.add(diffEntry(path, before.get(key), null));
                } else {
                    changes.addAll(fieldDiffs(before.get(key), after.get(key), path));
                }
            }
            return changes;
        }
        if (bothArr) {
            if (!before.equals(after)) {
                changes.add(diffEntry(prefix.isEmpty() ? "." : prefix, before, after));
            }
            return changes;
        }
        // Type mismatch (object vs scalar, etc.) or two scalars - compare as a whole leaf.
        if (!before.equals(after)) {
            changes.add(diffEntry(prefix.isEmpty() ? "." : prefix, before, after));
        }
        return changes;
    }

    /** {index in left, index in right} for each matched pair, by identifier first, then stable key. */
    private record MatchResult(List<int[]> pairs, List<JsonNode> removed, List<JsonNode> added, List<String> warnings) {
    }

    private static MatchResult matchPairs(final List<JsonNode> left, final List<JsonNode> right, final String collection) {
        final Map<String, Integer> leftById = new LinkedHashMap<>();
        final Map<String, Integer> leftBySk = new LinkedHashMap<>();
        final Map<String, Integer> rightById = new LinkedHashMap<>();
        final Map<String, Integer> rightBySk = new LinkedHashMap<>();
        final List<String> warnings = new ArrayList<>();

        index(left, collection, leftById, leftBySk, warnings, "left");
        index(right, collection, rightById, rightBySk, warnings, "right");

        final List<int[]> pairs = new ArrayList<>();
        final Set<Integer> usedLeft = new HashSet<>();
        final Set<Integer> usedRight = new HashSet<>();

        for (final Map.Entry<String, Integer> e : leftById.entrySet()) {
            final Integer rIdx = rightById.get(e.getKey());
            if (rIdx == null) {
                continue;
            }
            pairs.add(new int[]{e.getValue(), rIdx});
            usedLeft.add(e.getValue());
            usedRight.add(rIdx);
        }
        for (final Map.Entry<String, Integer> e : leftBySk.entrySet()) {
            final int lIdx = e.getValue();
            if (usedLeft.contains(lIdx)) {
                continue;
            }
            final Integer rIdx = rightBySk.get(e.getKey());
            if (rIdx == null || usedRight.contains(rIdx)) {
                continue;
            }
            pairs.add(new int[]{lIdx, rIdx});
            usedLeft.add(lIdx);
            usedRight.add(rIdx);
        }

        final List<JsonNode> removed = new ArrayList<>();
        for (int i = 0; i < left.size(); i++) {
            if (!usedLeft.contains(i) && left.get(i).isObject()) {
                removed.add(left.get(i));
            }
        }
        final List<JsonNode> added = new ArrayList<>();
        for (int i = 0; i < right.size(); i++) {
            if (!usedRight.contains(i) && right.get(i).isObject()) {
                added.add(right.get(i));
            }
        }
        return new MatchResult(pairs, removed, added, warnings);
    }

    private static void index(final List<JsonNode> items, final String collection,
                               final Map<String, Integer> byId, final Map<String, Integer> byStable,
                               final List<String> warnings, final String side) {
        for (int i = 0; i < items.size(); i++) {
            final JsonNode item = items.get(i);
            if (!item.isObject()) {
                continue;
            }
            final String ident = item.path("identifier").asText(null);
            if (ident != null && !ident.isBlank()) {
                byId.put(ident, i);
            }
            final String sk = stableKey(item, collection);
            if (byStable.containsKey(sk)) {
                warnings.add("duplicate stable key on " + side + " (" + collection + "): " + sk);
            } else {
                byStable.put(sk, i);
            }
        }
    }

    private static String pgPath(final String parentPath, final JsonNode pg) {
        String name = pg.path("name").asText(null);
        if (name == null || name.isBlank()) {
            name = pg.path("identifier").asText("?");
        }
        return parentPath.isEmpty() ? name : parentPath + "/" + name;
    }

    private static List<JsonNode> asObjectList(final JsonNode arr) {
        final List<JsonNode> out = new ArrayList<>();
        if (arr != null && arr.isArray()) {
            for (final JsonNode n : arr) {
                out.add(n);
            }
        }
        return out;
    }

    private static ObjectNode scalarPgFields(final JsonNode pg, final Set<String> ignoreKeys) {
        final Set<String> skip = new LinkedHashSet<>(ALL_CHILD_COLLECTIONS_INCLUDING_PG);
        skip.addAll(ignoreKeys);
        skip.add("variables");
        final ObjectNode out = MAPPER.createObjectNode();
        final Iterator<Map.Entry<String, JsonNode>> it = pg.fields();
        while (it.hasNext()) {
            final Map.Entry<String, JsonNode> e = it.next();
            if (skip.contains(e.getKey())) {
                continue;
            }
            final JsonNode v = e.getValue();
            if (v.isObject() || v.isArray()) {
                continue;
            }
            out.set(e.getKey(), normalize(v, ignoreKeys));
        }
        return out;
    }

    private static void addChangedEntry(final List<Map<String, Object>> changes, final String componentType,
                                         final String path, final String name, final Map<String, Object> fd) {
        final Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("kind", "changed");
        entry.put("component_type", componentType);
        entry.put("path", path);
        entry.put("name", name);
        entry.put("field", fd.get("path"));
        entry.put("before", fd.get("before"));
        entry.put("after", fd.get("after"));
        changes.add(entry);
    }

    private static void diffProcessGroup(final JsonNode left, final JsonNode right, final String path,
                                          final Set<String> ignoreKeys, final List<Map<String, Object>> changes,
                                          final List<String> warnings, final int maxChanges) {
        if (changes.size() >= maxChanges) {
            return;
        }
        final String pgName = firstNonBlank(left.path("name").asText(null), right.path("name").asText(null), null);

        // Scalar / simple PG attributes.
        final JsonNode leftScalar = scalarPgFields(left, ignoreKeys);
        final JsonNode rightScalar = scalarPgFields(right, ignoreKeys);
        for (final Map<String, Object> fd : fieldDiffs(leftScalar, rightScalar, "")) {
            if (changes.size() >= maxChanges) {
                return;
            }
            addChangedEntry(changes, "processGroup", path, pgName, fd);
        }

        // Variables map, if present.
        if (!ignoreKeys.contains("variables")) {
            final JsonNode lv = left.path("variables").isObject() ? left.get("variables") : MAPPER.createObjectNode();
            final JsonNode rv = right.path("variables").isObject() ? right.get("variables") : MAPPER.createObjectNode();
            for (final Map<String, Object> fd : fieldDiffs(normalize(lv, ignoreKeys), normalize(rv, ignoreKeys), "variables")) {
                if (changes.size() >= maxChanges) {
                    return;
                }
                addChangedEntry(changes, "processGroup", path, pgName, fd);
            }
        }

        for (final String collection : CHILD_COLLECTIONS) {
            final List<JsonNode> leftItems = asObjectList(left.get(collection));
            final List<JsonNode> rightItems = asObjectList(right.get(collection));
            final MatchResult mr = matchPairs(leftItems, rightItems, collection);
            warnings.addAll(mr.warnings());

            final String singular = collection.endsWith("s") ? collection.substring(0, collection.length() - 1) : collection;

            for (final JsonNode item : mr.removed()) {
                if (changes.size() >= maxChanges) {
                    return;
                }
                changes.add(removedOrAddedEntry("removed", singular, collection, path, item));
            }
            for (final JsonNode item : mr.added()) {
                if (changes.size() >= maxChanges) {
                    return;
                }
                changes.add(removedOrAddedEntry("added", singular, collection, path, item));
            }

            for (final int[] pair : mr.pairs()) {
                if (changes.size() >= maxChanges) {
                    return;
                }
                final JsonNode leftItem = leftItems.get(pair[0]);
                final JsonNode rightItem = rightItems.get(pair[1]);
                final JsonNode ln = normalize(stripKey(leftItem, "processGroups"), ignoreKeys);
                final JsonNode rn = normalize(stripKey(rightItem, "processGroups"), ignoreKeys);
                final List<Map<String, Object>> fieldChanges = fieldDiffs(ln, rn, "");
                if (fieldChanges.isEmpty()) {
                    continue;
                }
                final List<Map<String, Object>> shown = fieldChanges.subList(0, Math.min(25, fieldChanges.size()));
                final String itemName = firstNonBlank(leftItem.path("name").asText(null), rightItem.path("name").asText(null), null);
                final Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("kind", "changed");
                entry.put("component_type", singular);
                entry.put("collection", collection);
                entry.put("path", path + "/" + firstNonBlank(leftItem.path("name").asText(null), stableKey(leftItem, collection), "?"));
                entry.put("name", itemName);
                entry.put("identifier", firstNonBlank(leftItem.path("identifier").asText(null), rightItem.path("identifier").asText(null), null));
                entry.put("type", firstNonBlank(leftItem.path("type").asText(null), leftItem.path("componentType").asText(null), null));
                entry.put("fields", shown.stream().map(fc -> fc.get("path")).toList());
                entry.put("field_changes", shown);
                entry.put("field_changes_truncated", fieldChanges.size() > shown.size());
                entry.put("field_change_count", fieldChanges.size());
                changes.add(entry);
            }
        }

        // Recurse into child process groups.
        final List<JsonNode> leftPgs = asObjectList(left.get("processGroups"));
        final List<JsonNode> rightPgs = asObjectList(right.get("processGroups"));
        final MatchResult pgMatch = matchPairs(leftPgs, rightPgs, "processGroups");
        warnings.addAll(pgMatch.warnings());

        for (final JsonNode item : pgMatch.removed()) {
            if (changes.size() >= maxChanges) {
                return;
            }
            changes.add(pgRemovedOrAddedEntry("removed", path, item));
        }
        for (final JsonNode item : pgMatch.added()) {
            if (changes.size() >= maxChanges) {
                return;
            }
            changes.add(pgRemovedOrAddedEntry("added", path, item));
        }
        for (final int[] pair : pgMatch.pairs()) {
            if (changes.size() >= maxChanges) {
                return;
            }
            final JsonNode leftPg = leftPgs.get(pair[0]);
            final JsonNode rightPg = rightPgs.get(pair[1]);
            diffProcessGroup(leftPg, rightPg, pgPath(path, leftPg), ignoreKeys, changes, warnings, maxChanges);
        }
    }

    private static JsonNode stripKey(final JsonNode item, final String key) {
        if (!item.has(key)) {
            return item;
        }
        final ObjectNode copy = ((ObjectNode) item).deepCopy();
        copy.remove(key);
        return copy;
    }

    private static Map<String, Object> removedOrAddedEntry(final String kind, final String singular, final String collection,
                                                             final String path, final JsonNode item) {
        final Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("kind", kind);
        entry.put("component_type", singular);
        entry.put("collection", collection);
        entry.put("path", path + "/" + firstNonBlank(item.path("name").asText(null), stableKey(item, collection), "?"));
        entry.put("name", item.path("name").asText(null));
        entry.put("identifier", item.path("identifier").asText(null));
        entry.put("type", firstNonBlank(item.path("type").asText(null), item.path("componentType").asText(null), null));
        return entry;
    }

    private static Map<String, Object> pgRemovedOrAddedEntry(final String kind, final String path, final JsonNode item) {
        final Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("kind", kind);
        entry.put("component_type", "processGroup");
        entry.put("collection", "processGroups");
        entry.put("path", pgPath(path, item));
        entry.put("name", item.path("name").asText(null));
        entry.put("identifier", item.path("identifier").asText(null));
        return entry;
    }
}
