package com.example.interlock.domain;

public enum VehicleType {
    EMERGENCY(100),
    TRUCK(30),
    FORKLIFT(20),
    EMPLOYEE_VEHICLE(10);

    private final int priorityWeight;

    VehicleType(int priorityWeight) {
        this.priorityWeight = priorityWeight;
    }

    public int priorityWeight() {
        return priorityWeight;
    }
}