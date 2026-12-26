package dev.sluice.model;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.cfg.JsonNodeFeature;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Parses and validates the JSON payload of a stream entry.
 *
 * <pre>
 * {"table":"orders","op":"insert","data":{"id":1,"amount":"10.50"}}
 * {"table":"orders","op":"update","data":{"status":"PAID"},"where":{"id":1}}
 * </pre>
 *
 * Table and column names must be plain identifiers; values are always bound as parameters.
 */
public final class CommandParser {

    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]{0,63}");

    private final ObjectMapper mapper = new ObjectMapper()
            // Keep exact decimals (amounts!) instead of lossy doubles.
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .configure(JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES, false);
    private final Set<String> allowedTables;

    /** @param allowedTables tables Sluice may write to; empty means any table */
    public CommandParser(Set<String> allowedTables) {
        this.allowedTables = allowedTables;
    }

    public WriteCommand parse(String json) throws InvalidCommandException {
        if (json == null || json.isBlank()) throw new InvalidCommandException("empty payload");
        JsonNode root;
        try {
            root = mapper.readTree(json);
        } catch (JsonProcessingException e) {
            throw new InvalidCommandException("malformed JSON: " + e.getOriginalMessage());
        }
        if (root == null || !root.isObject()) throw new InvalidCommandException("payload must be a JSON object");

        String table = text(root, "table");
        if (!IDENTIFIER.matcher(table).matches()) throw new InvalidCommandException("invalid table name: " + table);
        if (!allowedTables.isEmpty() && !allowedTables.contains(table)) {
            throw new InvalidCommandException("table not allowed: " + table);
        }

        WriteCommand.Op op;
        try {
            op = WriteCommand.Op.valueOf(text(root, "op").toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new InvalidCommandException("unknown op: " + root.path("op").asText());
        }

        Map<String, Object> data = columns(root, "data");
        Map<String, Object> where = columns(root, "where");

        switch (op) {
            case INSERT, UPSERT -> {
                if (data.isEmpty()) throw new InvalidCommandException(op + " needs non-empty 'data'");
            }
            case UPDATE -> {
                if (data.isEmpty()) throw new InvalidCommandException("UPDATE needs non-empty 'data'");
                if (where.isEmpty()) throw new InvalidCommandException("UPDATE needs non-empty 'where'");
            }
            case DELETE -> {
                if (where.isEmpty()) throw new InvalidCommandException("DELETE needs non-empty 'where'");
            }
        }
        return new WriteCommand(table, op, data, where);
    }

    private static String text(JsonNode root, String field) throws InvalidCommandException {
        JsonNode n = root.get(field);
        if (n == null || !n.isTextual() || n.asText().isBlank()) {
            throw new InvalidCommandException("missing or non-string '" + field + "'");
        }
        return n.asText();
    }

    private Map<String, Object> columns(JsonNode root, String field) throws InvalidCommandException {
        JsonNode n = root.get(field);
        if (n == null || n.isNull()) return Map.of();
        if (!n.isObject()) throw new InvalidCommandException("'" + field + "' must be an object");
        Map<String, Object> out = new LinkedHashMap<>();
        for (Iterator<Map.Entry<String, JsonNode>> it = n.fields(); it.hasNext(); ) {
            Map.Entry<String, JsonNode> e = it.next();
            if (!IDENTIFIER.matcher(e.getKey()).matches()) {
                throw new InvalidCommandException("invalid column name: " + e.getKey());
            }
            out.put(e.getKey(), toJdbcValue(e.getValue()));
        }
        return out;
    }

    /** JSON scalars map to JDBC values; nested objects/arrays are stored as JSON text. */
    private Object toJdbcValue(JsonNode v) {
        if (v.isNull()) return null;
        if (v.isTextual()) return v.asText();
        if (v.isBoolean()) return v.asBoolean();
        if (v.isIntegralNumber()) return v.bigIntegerValue().bitLength() < 64 ? v.longValue() : v.bigIntegerValue();
        if (v.isNumber()) return v.decimalValue();
        return v.toString();
    }
}
