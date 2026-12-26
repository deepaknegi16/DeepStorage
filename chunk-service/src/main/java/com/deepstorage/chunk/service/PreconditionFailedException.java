package com.deepstorage.chunk.service;

/** An upload whose {@link WriteCondition} does not hold. Nothing was changed. */
public class PreconditionFailedException extends RuntimeException {

    private final boolean objectExists;

    PreconditionFailedException(boolean objectExists) {
        super(objectExists ? "The object at this key does not satisfy the request's conditions"
                : "The request requires an existing object, and there is none at this key");
        this.objectExists = objectExists;
    }

    public boolean objectExists() {
        return objectExists;
    }
}
