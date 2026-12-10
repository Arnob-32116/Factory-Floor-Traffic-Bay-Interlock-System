package com.example.interlock;

import com.example.interlock.api.HttpApi;
import com.example.interlock.application.JunctionService;
import com.example.interlock.domain.Approach;
import com.example.interlock.domain.TimingConfig;
import com.example.interlock.infra.ControllerSimulator;
import com.example.interlock.infra.SqliteRepository;

import java.nio.file.Path;

public final class Main {

    private static final String DB_PATH =
            Path.of(System.getProperty("user.home"), ".interlock", "interlock.db").toString();

    public static void main(String[] args) throws Exception {
        ControllerSimulator controller = new ControllerSimulator();
        SqliteRepository repo = new SqliteRepository(DB_PATH);
        JunctionService service = new JunctionService(controller, repo);

        // Load persisted junctions first (if any), then create A only if it doesn't exist yet.
        service.loadOnStartup();
        try {
            service.createJunction("A", Approach.NORTH, TimingConfig.defaults());
        } catch (IllegalStateException alreadyExists) {
            // A already loaded from the DB. Nothing to do.
        }

        HttpApi api = new HttpApi(service, 8080);
        api.start();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            api.stop();
            service.close();
            controller.close();
        }));

        System.out.println("Interlock API running on http://localhost:8080");
        System.out.println("Database: " + DB_PATH);
    }
}