package com.example.interlock;

import com.example.interlock.api.HttpApi;
import com.example.interlock.application.JunctionService;
import com.example.interlock.domain.Approach;
import com.example.interlock.domain.TimingConfig;
import com.example.interlock.infra.ControllerSimulator;
import com.example.interlock.infra.SqliteRepository;

import java.nio.file.Files;
import java.nio.file.Path;

public final class Main {

    private static final String DB_PATH =
            System.getenv().getOrDefault("DB_PATH", "interlock.db");

    public static void main(String[] args) throws Exception {
        // Ensure the directory for the DB exists (for relative paths, this is the working dir,
        // which already exists — but for absolute paths on Render, the parent may not).
        Path dbFile = Path.of(DB_PATH).toAbsolutePath();
        if (dbFile.getParent() != null) {
            Files.createDirectories(dbFile.getParent());
        }
        System.out.println("Database path: " + dbFile);

        ControllerSimulator controller = new ControllerSimulator();
        SqliteRepository repo = new SqliteRepository(dbFile.toString());
        JunctionService service = new JunctionService(controller, repo);

        service.loadOnStartup();
        try {
            service.createJunction("A", Approach.NORTH, TimingConfig.defaults());
        } catch (IllegalStateException alreadyExists) {
            // A already loaded from the DB. Nothing to do.
        }

        // Render provides the port via the PORT env var.
        int port = Integer.parseInt(System.getenv().getOrDefault("PORT", "8080"));
        HttpApi api = new HttpApi(service, port);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            api.stop();
            service.close();
            controller.close();
        }));

        System.out.println("Interlock API running on port " + port);
    }
}