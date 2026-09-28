package com.deepstorage.chunk.metadata;

import org.junit.jupiter.api.DisplayName;

import java.util.Map;

@DisplayName("InMemoryMetadataStore")
class InMemoryMetadataStoreTest extends MetadataStoreContractTest {

    private InMemoryMetadataStore inMemory;

    @Override
    protected MetadataStore createStore() {
        inMemory = new InMemoryMetadataStore();
        return inMemory;
    }

    @Override
    protected int refCount(String hash) {
        return inMemory.refCount(hash);
    }

    @Override
    protected Map<String, Integer> refCounts() {
        return inMemory.refCounts();
    }

    @Override
    protected int objectCount() {
        return inMemory.objectCount();
    }
}
