package dev.sluice.model;

import java.util.Map;

/**
 * One write that a service wants applied to the database.
 *
 * @param table target table
 * @param op    the operation
 * @param data  column -> value to insert / set (unused for DELETE)
 * @param where column -> value equality filters, ANDed together (UPDATE and DELETE only)
 */
public record WriteCommand(String table, Op op, Map<String, Object> data, Map<String, Object> where) {

    public enum Op { INSERT, UPSERT, UPDATE, DELETE }

    public WriteCommand {
        data = data == null ? Map.of() : data;
        where = where == null ? Map.of() : where;
    }
}
