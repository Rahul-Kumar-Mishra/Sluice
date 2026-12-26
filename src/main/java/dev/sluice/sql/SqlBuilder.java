package dev.sluice.sql;

import dev.sluice.model.WriteCommand;
import dev.sluice.model.WriteCommand.Op;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Turns write commands into MySQL statements. Identifiers are validated by the parser and backtick-quoted here;
 * values are always bound parameters.
 */
public final class SqlBuilder {

    private SqlBuilder() {
    }

    /**
     * Builds SQL for a list of commands, keeping their order. Consecutive INSERTs (or UPSERTs) into the same table
     * with the same columns are merged into one multi-row statement.
     */
    public static List<SqlStatement> plan(List<WriteCommand> commands) {
        List<SqlStatement> out = new ArrayList<>();
        int i = 0;
        while (i < commands.size()) {
            WriteCommand first = commands.get(i);
            int j = i + 1;
            if (first.op() == Op.INSERT || first.op() == Op.UPSERT) {
                while (j < commands.size() && sameInsertShape(first, commands.get(j))) j++;
                out.add(insert(commands.subList(i, j)));
            } else {
                out.add(single(first));
            }
            i = j;
        }
        return out;
    }

    public static SqlStatement single(WriteCommand c) {
        return switch (c.op()) {
            case INSERT, UPSERT -> insert(List.of(c));
            case UPDATE -> update(c);
            case DELETE -> delete(c);
        };
    }

    private static boolean sameInsertShape(WriteCommand a, WriteCommand b) {
        return a.op() == b.op() && a.table().equals(b.table()) && a.data().keySet().equals(b.data().keySet());
    }

    /** All rows share the first row's op, table and columns. */
    private static SqlStatement insert(List<WriteCommand> rows) {
        WriteCommand first = rows.get(0);
        List<String> cols = List.copyOf(first.data().keySet());
        String row = cols.stream().map(c -> "?").collect(Collectors.joining(", ", "(", ")"));

        StringBuilder sql = new StringBuilder("INSERT INTO ").append(q(first.table()))
                .append(cols.stream().map(SqlBuilder::q).collect(Collectors.joining(", ", " (", ")")))
                .append(" VALUES ");
        List<Object> params = new ArrayList<>(rows.size() * cols.size());
        for (int r = 0; r < rows.size(); r++) {
            if (r > 0) sql.append(", ");
            sql.append(row);
            Map<String, Object> data = rows.get(r).data();
            for (String col : cols) params.add(data.get(col));
        }
        if (first.op() == Op.UPSERT) {
            // Uses VALUES() which works on both MySQL 5.7 and 8.x.
            sql.append(" ON DUPLICATE KEY UPDATE ")
                    .append(cols.stream().map(c -> q(c) + " = VALUES(" + q(c) + ")").collect(Collectors.joining(", ")));
        }
        return new SqlStatement(sql.toString(), params, rows.size());
    }

    private static SqlStatement update(WriteCommand c) {
        List<Object> params = new ArrayList<>(c.data().values());
        String set = c.data().keySet().stream().map(k -> q(k) + " = ?").collect(Collectors.joining(", "));
        String sql = "UPDATE " + q(c.table()) + " SET " + set + where(c.where(), params);
        return new SqlStatement(sql, params, 1);
    }

    private static SqlStatement delete(WriteCommand c) {
        List<Object> params = new ArrayList<>();
        String sql = "DELETE FROM " + q(c.table()) + where(c.where(), params);
        return new SqlStatement(sql, params, 1);
    }

    private static String where(Map<String, Object> where, List<Object> params) {
        List<String> parts = new ArrayList<>();
        for (Map.Entry<String, Object> e : where.entrySet()) {
            if (e.getValue() == null) {
                parts.add(q(e.getKey()) + " IS NULL");
            } else {
                parts.add(q(e.getKey()) + " = ?");
                params.add(e.getValue());
            }
        }
        return " WHERE " + String.join(" AND ", parts);
    }

    private static String q(String identifier) {
        return "`" + identifier + "`";
    }
}
