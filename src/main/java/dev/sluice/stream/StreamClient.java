package dev.sluice.stream;

import dev.sluice.config.SluiceConfig;
import redis.clients.jedis.JedisPooled;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.params.XAddParams;
import redis.clients.jedis.params.XAutoClaimParams;
import redis.clients.jedis.params.XPendingParams;
import redis.clients.jedis.params.XReadGroupParams;
import redis.clients.jedis.resps.StreamEntry;
import redis.clients.jedis.resps.StreamPendingEntry;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Thin wrapper over the Redis stream commands Sluice uses (consumer groups). */
public final class StreamClient implements AutoCloseable {

    /** Stream entry field that holds the JSON command. */
    public static final String PAYLOAD_FIELD = "cmd";

    private final JedisPooled redis;
    private final String stream;
    private final String group;
    private final String consumer;
    private final String deadLetter;

    public StreamClient(SluiceConfig cfg) {
        this.redis = new JedisPooled(java.net.URI.create(cfg.redisUri()));
        this.stream = cfg.streamKey();
        this.group = cfg.group();
        this.consumer = cfg.consumer();
        this.deadLetter = cfg.deadLetterStream();
    }

    /** Creates the consumer group (and the stream) if it does not exist yet. */
    public void ensureGroup() {
        try {
            redis.xgroupCreate(stream, group, new StreamEntryID(0, 0), true);
        } catch (JedisDataException e) {
            if (e.getMessage() == null || !e.getMessage().startsWith("BUSYGROUP")) throw e;
        }
    }

    /** New entries never delivered to any consumer of the group. Blocks up to blockMs when empty. */
    public List<StreamEntry> readNew(int count, long blockMs) {
        return read(StreamEntryID.XREADGROUP_UNDELIVERED_ENTRY, count, blockMs);
    }

    /** Entries already delivered to this consumer but not acked (e.g. before a crash/restart), with id > after. */
    public List<StreamEntry> readOwnPending(StreamEntryID after, int count) {
        return read(after, count, 0);
    }

    private List<StreamEntry> read(StreamEntryID from, int count, long blockMs) {
        XReadGroupParams params = XReadGroupParams.xReadGroupParams().count(count);
        if (blockMs > 0) params.block((int) blockMs);
        List<Map.Entry<String, List<StreamEntry>>> res =
                redis.xreadGroup(group, consumer, params, Map.of(stream, from));
        if (res == null || res.isEmpty()) return List.of();
        List<StreamEntry> entries = res.get(0).getValue();
        return entries == null ? List.of() : entries;
    }

    /** Takes over entries that have been pending longer than minIdleMs on any consumer (crashed peer or our own failed retries). */
    public List<StreamEntry> claimIdle(long minIdleMs, int count) {
        Map.Entry<StreamEntryID, List<StreamEntry>> res = redis.xautoclaim(
                stream, group, consumer, minIdleMs, new StreamEntryID(0, 0),
                XAutoClaimParams.xAutoClaimParams().count(count));
        return res == null || res.getValue() == null ? List.of() : res.getValue();
    }

    /** How many times this entry has been delivered (1 on first delivery). */
    public long deliveryCount(StreamEntryID id) {
        List<StreamPendingEntry> p = redis.xpending(stream, group,
                XPendingParams.xPendingParams(id, id, 1));
        return p.isEmpty() ? 0 : p.get(0).getDeliveredTimes();
    }

    public void ack(List<StreamEntryID> ids, boolean delete) {
        if (ids.isEmpty()) return;
        StreamEntryID[] arr = ids.toArray(StreamEntryID[]::new);
        redis.xack(stream, group, arr);
        if (delete) redis.xdel(stream, arr);
    }

    /** Copies the entry to the dead-letter stream with the failure reason. Caller acks the original. */
    public void deadLetter(StreamEntry entry, String reason, long deliveries) {
        Map<String, String> fields = new LinkedHashMap<>(entry.getFields());
        fields.put("sluice_original_id", entry.getID().toString());
        fields.put("sluice_error", reason == null ? "unknown" : reason);
        fields.put("sluice_deliveries", String.valueOf(deliveries));
        fields.put("sluice_failed_at", String.valueOf(System.currentTimeMillis()));
        redis.xadd(deadLetter, XAddParams.xAddParams(), fields);
    }

    /** Entries in the stream not yet acked by the group (lag), or -1 if unknown. */
    public long lag() {
        try {
            return redis.xinfoGroups(stream).stream()
                    .filter(g -> group.equals(g.getName()))
                    .findFirst()
                    .map(g -> g.getGroupInfo().get("lag") instanceof Long lag ? lag + g.getPending() : -1L)
                    .orElse(-1L);
        } catch (RuntimeException e) {
            return -1;
        }
    }

    @Override
    public void close() {
        redis.close();
    }
}
