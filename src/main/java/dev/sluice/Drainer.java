package dev.sluice;

import dev.sluice.config.SluiceConfig;
import dev.sluice.db.MySqlWriter;
import dev.sluice.model.CommandParser;
import dev.sluice.model.InvalidCommandException;
import dev.sluice.model.WriteCommand;
import dev.sluice.stream.StreamClient;
import dev.sluice.throttle.RateLimiter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.exceptions.JedisException;
import redis.clients.jedis.resps.StreamEntry;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The drain loop: read a batch from the Redis stream, wait for the rate limiter, write the batch to MySQL in one
 * transaction, ack. Delivery is at-least-once: an entry is acked only after its write committed.
 *
 * <ul>
 *   <li>Bad payloads go to the dead-letter stream immediately.</li>
 *   <li>If a batch fails because of the data, each command is retried alone so one bad row can't block the rest.
 *       A command that keeps failing stays pending, is re-claimed after reclaim.minIdleMs, and goes to the
 *       dead-letter stream after retry.maxDeliveries attempts.</li>
 *   <li>If the database is unreachable nothing is acked or dead-lettered; the loop backs off and retries.</li>
 * </ul>
 */
public final class Drainer {

    private static final Logger log = LoggerFactory.getLogger(Drainer.class);

    private final SluiceConfig cfg;
    private final StreamClient stream;
    private final MySqlWriter db;
    private final CommandParser parser;
    private final RateLimiter limiter;

    private volatile boolean running = true;
    private long backoffMs = 0;
    private List<StreamEntry> inHand = List.of();
    private long lastReclaim = 0;
    private long lastStats = System.currentTimeMillis();

    private final AtomicLong written = new AtomicLong();
    private final AtomicLong deadLettered = new AtomicLong();
    private final AtomicLong retried = new AtomicLong();

    public Drainer(SluiceConfig cfg, StreamClient stream, MySqlWriter db) {
        this.cfg = cfg;
        this.stream = stream;
        this.db = db;
        this.parser = new CommandParser(cfg.allowedTables());
        this.limiter = new RateLimiter(cfg.opsPerSecond());
    }

    public void stop() {
        running = false;
    }

    public void run() {
        stream.ensureGroup();
        log.info("Sluice draining {} (group={}, consumer={}) at <= {} ops/s, batch {}",
                cfg.streamKey(), cfg.group(), cfg.consumer(), cfg.opsPerSecond(), cfg.batchSize());

        // Finish whatever this consumer had in flight before a restart.
        drainOwnPending();

        while (running) {
            try {
                // Retry a batch the DB couldn't take straight from memory: re-reading it from Redis
                // would count each retry as a delivery and use up the entry's retry.maxDeliveries.
                if (!inHand.isEmpty()) {
                    List<StreamEntry> batch = inHand;
                    inHand = List.of();
                    process(batch);
                    continue;
                }

                if (System.currentTimeMillis() - lastReclaim >= cfg.reclaimIntervalMs()) {
                    lastReclaim = System.currentTimeMillis();
                    List<StreamEntry> claimed = stream.claimIdle(cfg.reclaimMinIdleMs(), cfg.batchSize());
                    if (!claimed.isEmpty()) {
                        log.info("Re-claimed {} idle pending entries", claimed.size());
                        process(claimed);
                    }
                }

                List<StreamEntry> entries = stream.readNew(cfg.batchSize(), cfg.readBlockMs());
                if (!entries.isEmpty()) process(entries);

                logStats();
            } catch (DatabaseUnavailableException e) {
                inHand = e.unwritten;
                backOff("database unavailable: " + e.getCause().getMessage());
            } catch (JedisException e) {
                backOff("redis error: " + e.getMessage());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                running = false;
            } catch (RuntimeException e) {
                log.error("Unexpected error in drain loop", e);
                backOff("unexpected error");
            }
        }
        log.info("Sluice stopped. written={}, retried={}, deadLettered={}", written, retried, deadLettered);
    }

    private void drainOwnPending() {
        StreamEntryID cursor = new StreamEntryID(0, 0);
        while (running) {
            try {
                List<StreamEntry> pending = stream.readOwnPending(cursor, cfg.batchSize());
                if (pending.isEmpty()) return;
                log.info("Resuming {} entries left pending by this consumer", pending.size());
                process(pending);
                // Move past this page; entries that failed again stay pending for the idle reclaim.
                cursor = pending.get(pending.size() - 1).getID();
            } catch (DatabaseUnavailableException e) {
                // Leave the cursor where it is so the same page is read again after the backoff.
                backOff("database unavailable: " + e.getCause().getMessage());
            } catch (JedisException e) {
                backOff("redis error: " + e.getMessage());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                running = false;
            }
        }
    }

    private void process(List<StreamEntry> entries) throws InterruptedException, DatabaseUnavailableException {
        List<StreamEntry> valid = new ArrayList<>(entries.size());
        List<WriteCommand> commands = new ArrayList<>(entries.size());
        List<StreamEntryID> toAck = new ArrayList<>();

        for (StreamEntry e : entries) {
            if (e.getFields() == null) { // entry was deleted (XDEL) while pending
                toAck.add(e.getID());
                continue;
            }
            try {
                commands.add(parser.parse(e.getFields().get(StreamClient.PAYLOAD_FIELD)));
                valid.add(e);
            } catch (InvalidCommandException ex) {
                log.warn("Dead-lettering {}: {}", e.getID(), ex.getMessage());
                stream.deadLetter(e, ex.getMessage(), stream.deliveryCount(e.getID()));
                deadLettered.incrementAndGet();
                toAck.add(e.getID());
            }
        }

        if (!commands.isEmpty()) {
            limiter.acquire(commands.size());
            try {
                db.writeBatch(commands);
                valid.forEach(e -> toAck.add(e.getID()));
                written.addAndGet(commands.size());
            } catch (SQLException ex) {
                if (MySqlWriter.isTransient(ex)) {
                    stream.ack(toAck, cfg.deleteOnAck());
                    throw new DatabaseUnavailableException(ex, valid);
                }
                log.warn("Batch of {} failed ({}); retrying one by one", commands.size(), ex.getMessage());
                writeIndividually(valid, commands, toAck);
            }
        }

        stream.ack(toAck, cfg.deleteOnAck());
        backoffMs = 0;
    }

    /** Adds the ids that are done (written or dead-lettered) to {@code done}. Others stay pending for a later retry. */
    private void writeIndividually(List<StreamEntry> entries, List<WriteCommand> commands, List<StreamEntryID> done)
            throws DatabaseUnavailableException {
        for (int i = 0; i < commands.size(); i++) {
            StreamEntry e = entries.get(i);
            try {
                db.writeOne(commands.get(i));
                written.incrementAndGet();
                done.add(e.getID());
            } catch (SQLException ex) {
                if (MySqlWriter.isTransient(ex)) {
                    stream.ack(done, cfg.deleteOnAck());
                    throw new DatabaseUnavailableException(ex, List.copyOf(entries.subList(i, entries.size())));
                }
                long deliveries = stream.deliveryCount(e.getID());
                if (deliveries >= cfg.maxDeliveries()) {
                    log.warn("Dead-lettering {} after {} deliveries: {}", e.getID(), deliveries, ex.getMessage());
                    stream.deadLetter(e, ex.getMessage(), deliveries);
                    deadLettered.incrementAndGet();
                    done.add(e.getID());
                } else {
                    log.warn("Write of {} failed (delivery {}/{}), will retry: {}",
                            e.getID(), deliveries, cfg.maxDeliveries(), ex.getMessage());
                    retried.incrementAndGet();
                }
            }
        }
    }

    private void backOff(String reason) {
        backoffMs = backoffMs == 0 ? 500 : Math.min(backoffMs * 2, cfg.backoffMaxMs());
        log.warn("{}; backing off {} ms", reason, backoffMs);
        try {
            Thread.sleep(backoffMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            running = false;
        }
    }

    private void logStats() {
        long now = System.currentTimeMillis();
        if (now - lastStats < cfg.statsIntervalMs()) return;
        lastStats = now;
        log.info("stats written={} retried={} deadLettered={} backlog={}",
                written, retried, deadLettered, stream.lag());
    }

    /** The DB can't be reached right now; nothing should be counted as a failed attempt. */
    static final class DatabaseUnavailableException extends Exception {
        /** Entries read but not written or acked; retried from memory once the DB is back. */
        final transient List<StreamEntry> unwritten;

        DatabaseUnavailableException(SQLException cause, List<StreamEntry> unwritten) {
            super(cause);
            this.unwritten = unwritten;
        }
    }
}
