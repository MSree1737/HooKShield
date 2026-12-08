package com.hookshield.support;

/**
 * PostgreSQL functions the repositories call, stubbed for the in-memory H2 test database.
 * Tests run single-node, so the advisory lock has nothing to serialize.
 */
public final class H2Functions {

    private H2Functions() {
    }

    public static Integer advisoryXactLock(long key) {
        return null;
    }
}
