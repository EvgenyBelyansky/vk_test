package ru.vk_test;

import io.grpc.Server;
import io.grpc.ServerBuilder;

public class Main {
    private static final int PORT = 8080;
    private Server server;

    private void start() throws Exception {
        server = ServerBuilder.forPort(PORT)
                .addService(new KvStorageService())
                .build()
                .start();

        System.out.println("Server started on port " + PORT);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down...");
            Main.this.stop();
        }));
    }

    private void stop() {
        if (server != null) {
            server.shutdown();
        }
    }

    public static void main(String[] args) throws Exception {
        Main app = new Main();
        app.start();
        app.server.awaitTermination();
    }
}