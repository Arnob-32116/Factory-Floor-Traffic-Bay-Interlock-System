package com.example.interlock;

import com.example.interlock.api.HttpApi;
import com.example.interlock.application.JunctionService;
import com.example.interlock.domain.Approach;
import com.example.interlock.domain.TimingConfig;

public final class Main {

    public static void main(String[] args) throws Exception {
        JunctionService service = new JunctionService();
        service.createJunction("A", Approach.NORTH, TimingConfig.defaults());

        HttpApi api = new HttpApi(service, 8080);
        api.start();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            api.stop();
            service.close();
        }));

        System.out.println("Interlock API running on http://localhost:8080");
    }
}