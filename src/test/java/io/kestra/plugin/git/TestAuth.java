package io.kestra.plugin.git;

import io.kestra.core.models.property.Property;
import io.kestra.plugin.git.shared.AbstractCloningTask;

final class TestAuth {
    static final AbstractCloningTask.Auth CLONING_AUTH = AbstractCloningTask.Auth.builder()
        .username(Property.ofValue("unit-test-user@example.com"))
        .password(Property.ofValue("unit-test-password"))
        .build();

    private TestAuth() {
    }
}
