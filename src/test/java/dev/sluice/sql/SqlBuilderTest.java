package dev.sluice.sql;

import dev.sluice.model.WriteCommand;
import dev.sluice.model.WriteCommand.Op;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SqlBuilderTest {

    private static Map<String, Object> row(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
        return m;
    }

    @Test
    void mergesConsecutiveInsertsWithSameShape() {
        List<SqlStatement> plan = SqlBuilder.plan(List.of(
                new WriteCommand("orders", Op.INSERT, row("id", 1, "amt", 10), null),
                new WriteCommand("orders", Op.INSERT, row("id", 2, "amt", 20), null),
                new WriteCommand("orders", Op.INSERT, row("id", 3, "amt", 30), null)));
        assertEquals(1, plan.size());
        assertEquals("INSERT INTO `orders` (`id`, `amt`) VALUES (?, ?), (?, ?), (?, ?)", plan.get(0).sql());
        assertEquals(List.of(1, 10, 2, 20, 3, 30), plan.get(0).params());
        assertEquals(3, plan.get(0).commandCount());
    }

    @Test
    void keepsOrderAcrossDifferentShapes() {
        List<SqlStatement> plan = SqlBuilder.plan(List.of(
                new WriteCommand("a", Op.INSERT, row("x", 1), null),
                new WriteCommand("a", Op.UPDATE, row("x", 2), row("id", 9)),
                new WriteCommand("a", Op.INSERT, row("x", 3), null),
                new WriteCommand("b", Op.INSERT, row("x", 4), null),
                new WriteCommand("b", Op.INSERT, row("y", 5), null)));
        assertEquals(List.of(
                "INSERT INTO `a` (`x`) VALUES (?)",
                "UPDATE `a` SET `x` = ? WHERE `id` = ?",
                "INSERT INTO `a` (`x`) VALUES (?)",
                "INSERT INTO `b` (`x`) VALUES (?)",
                "INSERT INTO `b` (`y`) VALUES (?)"),
                plan.stream().map(SqlStatement::sql).toList());
    }

    @Test
    void sameColumnsInDifferentOrderStillMergeWithCorrectParams() {
        List<SqlStatement> plan = SqlBuilder.plan(List.of(
                new WriteCommand("t", Op.INSERT, row("a", 1, "b", 2), null),
                new WriteCommand("t", Op.INSERT, row("b", 4, "a", 3), null)));
        assertEquals(1, plan.size());
        assertEquals(List.of(1, 2, 3, 4), plan.get(0).params());
    }

    @Test
    void upsert() {
        SqlStatement s = SqlBuilder.single(new WriteCommand("t", Op.UPSERT, row("id", 1, "v", "x"), null));
        assertEquals("INSERT INTO `t` (`id`, `v`) VALUES (?, ?) ON DUPLICATE KEY UPDATE `id` = VALUES(`id`), `v` = VALUES(`v`)",
                s.sql());
    }

    @Test
    void deleteWithNullFilter() {
        Map<String, Object> where = new LinkedHashMap<>();
        where.put("id", 5);
        where.put("deleted_at", null);
        SqlStatement s = SqlBuilder.single(new WriteCommand("t", Op.DELETE, null, where));
        assertEquals("DELETE FROM `t` WHERE `id` = ? AND `deleted_at` IS NULL", s.sql());
        assertEquals(List.of(5), s.params());
    }

    @Test
    void updateParamsAreSetThenWhere() {
        SqlStatement s = SqlBuilder.single(new WriteCommand("t", Op.UPDATE,
                row("status", "PAID", "amt", 3), new HashMap<>(Map.of("id", 42))));
        assertEquals("UPDATE `t` SET `status` = ?, `amt` = ? WHERE `id` = ?", s.sql());
        assertEquals(List.of("PAID", 3, 42), s.params());
    }
}
