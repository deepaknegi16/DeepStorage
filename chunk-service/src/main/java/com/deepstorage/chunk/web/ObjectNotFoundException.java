package com.deepstorage.chunk.web;

public class ObjectNotFoundException extends RuntimeException {

    private final String key;

    public ObjectNotFoundException(String key) {
        super("No such object: " + key);
        this.key = key;
    }

    public String key() {
        return key;
    }
}
