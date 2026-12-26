package dev.sluice;

import dev.sluice.config.SluiceConfig;
import dev.sluice.db.MySqlWriter;
import dev.sluice.stream.StreamClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class Main {

    private static final Logger log = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) throws InterruptedException {
        SluiceConfig cfg = SluiceConfig.load();
        log.info("Starting with {}", cfg);

        StreamClient stream = new StreamClient(cfg);
        MySqlWriter db = new MySqlWriter(cfg);
        Drainer drainer = new Drainer(cfg, stream, db);

        Thread worker = new Thread(drainer::run, "sluice-drainer");
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutdown requested; finishing current batch");
            drainer.stop();
            try {
                worker.join(cfg.readBlockMs() + 30_000);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            db.close();
            stream.close();
        }, "sluice-shutdown"));

        worker.start();
        worker.join();
    }
}
