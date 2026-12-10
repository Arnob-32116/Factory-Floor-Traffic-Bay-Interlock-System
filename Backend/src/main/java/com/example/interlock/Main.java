package com.example.interlock;

import com.example.interlock.api.HttpApi;
import com.example.interlock.application.JunctionService;
import com.example.interlock.domain.Approach;
import com.example.interlock.domain.TimingConfig;
import com.example.interlock.infra.ControllerSimulator;

public final class Main {

    public static void main(String[] args) throws Exception {
        ControllerSimulator controller = new ControllerSimulator();
        JunctionService service = new JunctionService(controller);
        service.createJunction("A", Approach.NORTH, TimingConfig.defaults());

        HttpApi api = new HttpApi(service, 8080);
        api.start();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            api.stop();
            service.close();
            controller.close();
        }));

        System.out.println("Interlock API running on http://localhost:8080");
    }
}