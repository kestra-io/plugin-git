package io.kestra.plugin.git;

import java.nio.file.Files;
import java.util.Map;

import org.eclipse.jgit.api.Git;
import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.tenant.TenantService;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class SyncTrustedCaTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    @SuppressWarnings("removal")
    void innerCloneShouldCarryTrustedCaPemPath() throws Exception {
        var remote = Files.createTempDirectory("sync-trusted-ca-");
        try (var git = Git.init().setDirectory(remote.toFile()).call()) {
            Files.writeString(remote.resolve("README.md"), "hello");
            git.add().addFilepattern("README.md").call();
            git.commit().setMessage("init").setAuthor("t", "t@t.io").setCommitter("t", "t@t.io").call();
        }

        var sync = Sync.builder()
            .id("sync")
            .type(Sync.class.getName())
            .url(Property.ofValue(remote.toUri().toString()))
            .gitDirectory(Property.ofValue("_flows"))
            .trustedCaPemPath(Property.ofValue("/nonexistent/ca.pem"))
            .auth(TestAuth.CLONING_AUTH)
            .build();

        var runContext = runContextFactory.of(Map.of("flow", Map.of("namespace", "company.team", "id", "f", "tenantId", TenantService.MAIN_TENANT)));

        // the CA is only read when the transport is built, so this proves the inner Clone received it
        var exception = assertThrows(Exception.class, () -> sync.run(runContext));
        assertThat(exception.getMessage(), containsString("trustedCaPemPath"));
    }
}
