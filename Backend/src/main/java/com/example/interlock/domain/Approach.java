package com.example.interlock.domain;

public enum Approach {
    NORTH, SOUTH, EAST, WEST;

    public Approach opposite() {
        return switch (this) {
            case NORTH -> SOUTH;
            case SOUTH -> NORTH;
            case EAST -> WEST;
            case WEST -> EAST;
        };
    }

    public boolean conflictsWith(Approach other) {
        return this != other && this != opposite();
    }
}