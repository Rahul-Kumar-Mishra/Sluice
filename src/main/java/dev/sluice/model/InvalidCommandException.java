package dev.sluice.model;

/** The payload can never succeed (bad JSON, bad identifiers, ...). Goes straight to the dead-letter stream. */
public class InvalidCommandException extends Exception {
    public InvalidCommandException(String message) {
        super(message);
    }
}
