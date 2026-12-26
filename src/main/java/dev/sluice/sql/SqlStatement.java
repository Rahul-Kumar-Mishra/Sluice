package dev.sluice.sql;

import java.util.List;

/** A parameterized SQL statement plus how many write commands it covers. */
public record SqlStatement(String sql, List<Object> params, int commandCount) {
}
