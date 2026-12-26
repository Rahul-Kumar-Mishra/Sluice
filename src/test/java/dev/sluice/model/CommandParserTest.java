package dev.sluice.model;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class CommandParserTest {

    private final CommandParser parser = new CommandParser(Set.of());

    @Test
    void parsesInsertKeepingColumnOrderAndExactDecimals() throws Exception {
        WriteCommand c = parser.parse("""
                {"table":"orders","op":"insert","data":{"id":7,"amount":10.50,"paid":true,"meta":{"a":1},"note":null}}""");
        assertEquals("orders", c.table());
        assertEquals(WriteCommand.Op.INSERT, c.op());
        assertEquals(java.util.List.of("id", "amount", "paid", "meta", "note"), java.util.List.copyOf(c.data().keySet()));
        assertEquals(7L, c.data().get("id"));
        assertEquals(new BigDecimal("10.50"), c.data().get("amount"));
        assertEquals(true, c.data().get("paid"));
        assertEquals("{\"a\":1}", c.data().get("meta"));
        assertNull(c.data().get("note"));
    }

    @Test
    void opIsCaseInsensitive() throws Exception {
        assertEquals(WriteCommand.Op.UPSERT,
                parser.parse("{\"table\":\"t\",\"op\":\"UpSeRt\",\"data\":{\"a\":1}}").op());
    }

    @Test
    void rejectsSqlInIdentifiers() {
        assertThrows(InvalidCommandException.class,
                () -> parser.parse("{\"table\":\"t; DROP TABLE x\",\"op\":\"insert\",\"data\":{\"a\":1}}"));
        assertThrows(InvalidCommandException.class,
                () -> parser.parse("{\"table\":\"t\",\"op\":\"insert\",\"data\":{\"a`b\":1}}"));
    }

    @Test
    void updateAndDeleteRequireWhere() {
        assertThrows(InvalidCommandException.class,
                () -> parser.parse("{\"table\":\"t\",\"op\":\"update\",\"data\":{\"a\":1}}"));
        assertThrows(InvalidCommandException.class,
                () -> parser.parse("{\"table\":\"t\",\"op\":\"delete\"}"));
    }

    @Test
    void rejectsGarbage() {
        assertThrows(InvalidCommandException.class, () -> parser.parse(null));
        assertThrows(InvalidCommandException.class, () -> parser.parse("not json"));
        assertThrows(InvalidCommandException.class, () -> parser.parse("[1,2]"));
        assertThrows(InvalidCommandException.class,
                () -> parser.parse("{\"table\":\"t\",\"op\":\"merge\",\"data\":{\"a\":1}}"));
    }

    @Test
    void enforcesTableAllowList() throws Exception {
        CommandParser strict = new CommandParser(Set.of("orders"));
        assertNotNull(strict.parse("{\"table\":\"orders\",\"op\":\"insert\",\"data\":{\"a\":1}}"));
        assertThrows(InvalidCommandException.class,
                () -> strict.parse("{\"table\":\"users\",\"op\":\"insert\",\"data\":{\"a\":1}}"));
    }
}
