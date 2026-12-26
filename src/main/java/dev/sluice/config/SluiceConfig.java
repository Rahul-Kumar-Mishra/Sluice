package dev.sluice.config;

import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Locale;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * All runtime settings. Values come from (lowest to highest priority):
 * bundled sluice.properties, an optional external file (-Dsluice.config=path or SLUICE_CONFIG),
 * then environment variables (key "batch.size" -> env SLUICE_BATCH_SIZE).
 */
public record SluiceConfig(
        String redisUri,
        String streamKey,
        String group,
        String consumer,
        String deadLetterStream,
        int batchSize,
        double opsPerSecond,
        long readBlockMs,
        long reclaimMinIdleMs,
        long reclaimIntervalMs,
        int maxDeliveries,
        boolean deleteOnAck,
        long backoffMaxMs,
        long statsIntervalMs,
        String jdbcUrl,
        String dbUser,
        String dbPassword,
        int dbPoolSize,
        Set<String> allowedTables
) {

    public static SluiceConfig load() {
        Properties p = new Properties();
        try (InputStream in = SluiceConfig.class.getResourceAsStream("/sluice.properties")) {
            if (in != null) p.load(in);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot read bundled sluice.properties", e);
        }
        String external = System.getProperty("sluice.config", System.getenv("SLUICE_CONFIG"));
        if (external != null && !external.isBlank()) {
            try (Reader r = Files.newBufferedReader(Path.of(external))) {
                p.load(r);
            } catch (IOException e) {
                throw new IllegalStateException("Cannot read config file " + external, e);
            }
        }
        return from(p);
    }

    static SluiceConfig from(Properties p) {
        Lookup l = new Lookup(p);
        String consumer = l.str("stream.consumer", "");
        if (consumer.isBlank()) consumer = defaultConsumerName();

        SluiceConfig c = new SluiceConfig(
                l.str("redis.uri", "redis://localhost:6379"),
                l.str("stream.key", "sluice:writes"),
                l.str("stream.group", "sluice"),
                consumer,
                l.str("stream.deadLetter", "sluice:writes:dlq"),
                l.integer("batch.size", 200),
                l.dbl("rate.opsPerSecond", 500),
                l.lng("read.blockMs", 2000),
                l.lng("reclaim.minIdleMs", 30_000),
                l.lng("reclaim.intervalMs", 10_000),
                l.integer("retry.maxDeliveries", 5),
                l.bool("ack.delete", true),
                l.lng("backoff.maxMs", 30_000),
                l.lng("stats.intervalMs", 10_000),
                l.str("mysql.jdbcUrl", "jdbc:mysql://localhost:3306/app"),
                l.str("mysql.user", "root"),
                l.str("mysql.password", ""),
                l.integer("mysql.poolSize", 4),
                Arrays.stream(l.str("tables.allow", "").split(","))
                        .map(String::trim).filter(s -> !s.isEmpty())
                        .collect(Collectors.toUnmodifiableSet())
        );
        c.validate();
        return c;
    }

    private void validate() {
        if (batchSize < 1) throw new IllegalArgumentException("batch.size must be >= 1");
        if (opsPerSecond <= 0) throw new IllegalArgumentException("rate.opsPerSecond must be > 0");
        if (maxDeliveries < 1) throw new IllegalArgumentException("retry.maxDeliveries must be >= 1");
        if (dbPoolSize < 1) throw new IllegalArgumentException("mysql.poolSize must be >= 1");
    }

    /** Hides the DB password when the config is logged. */
    @Override
    public String toString() {
        return "SluiceConfig[redisUri=%s, stream=%s, group=%s, consumer=%s, dlq=%s, batchSize=%d, opsPerSecond=%s, "
                .formatted(redactUri(redisUri), streamKey, group, consumer, deadLetterStream, batchSize, opsPerSecond)
                + "maxDeliveries=%d, reclaimMinIdleMs=%d, deleteOnAck=%s, jdbcUrl=%s, dbUser=%s, poolSize=%d, allowedTables=%s]"
                .formatted(maxDeliveries, reclaimMinIdleMs, deleteOnAck, jdbcUrl, dbUser, dbPoolSize,
                        allowedTables.isEmpty() ? "*" : allowedTables);
    }

    private static String redactUri(String uri) {
        return uri.replaceAll("//[^@/]*@", "//***@");
    }

    private static String defaultConsumerName() {
        try {
            return InetAddress.getLocalHost().getHostName() + "-" + ProcessHandle.current().pid();
        } catch (IOException e) {
            return "sluice-" + ProcessHandle.current().pid();
        }
    }

    private record Lookup(Properties p) {
        String str(String key, String def) {
            String env = System.getenv("SLUICE_" + key.replace('.', '_').toUpperCase(Locale.ROOT));
            if (env != null) return env.trim();
            String v = p.getProperty(key);
            return v == null ? def : v.trim();
        }

        int integer(String key, int def) { return Integer.parseInt(str(key, String.valueOf(def))); }

        long lng(String key, long def) { return Long.parseLong(str(key, String.valueOf(def))); }

        double dbl(String key, double def) { return Double.parseDouble(str(key, String.valueOf(def))); }

        boolean bool(String key, boolean def) { return Boolean.parseBoolean(str(key, String.valueOf(def))); }
    }
}
