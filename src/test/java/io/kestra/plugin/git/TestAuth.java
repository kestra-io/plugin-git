package io.kestra.plugin.git;

import io.kestra.core.models.property.Property;
import io.kestra.plugin.git.shared.AbstractCloningTask;
import io.kestra.plugin.git.shared.AbstractKestraTask;

final class TestAuth {
    static final AbstractKestraTask.Auth AUTH = AbstractKestraTask.Auth.builder()
        .username(Property.ofValue("unit-test-user@example.com"))
        .password(Property.ofValue("unit-test-password"))
        .build();

    static final AbstractCloningTask.Auth CLONING_AUTH = AbstractCloningTask.Auth.builder()
        .username(Property.ofValue("unit-test-user@example.com"))
        .password(Property.ofValue("unit-test-password"))
        .build();

    private TestAuth() {
    }
}
