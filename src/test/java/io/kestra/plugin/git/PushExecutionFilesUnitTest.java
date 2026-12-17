package io.kestra.plugin.git;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.tenant.TenantService;
import io.kestra.core.utils.IdUtils;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class PushExecutionFilesUnitTest {
    private static final String NAMESPACE = "unit-test-ns";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void globsMatchOutputFileKeysAsGlobs() throws Exception {
        var uri = storedFile("file1.txt");
        var executionContext = executionContext(
            Map.of(
                "task1", Map.of(
                    "outputFiles", Map.of(
                        "report.csv", uri.toString(),
                        "report_csv", uri.toString(),
                        "reports/nested.csv", uri.toString(),
                        "notes.txt", uri.toString()
                    )
                )
            )
        );

        var content = task().instanceResourcesContentByPath(executionContext, Path.of("base"), List.of("*.csv"));

        assertThat(content.keySet(), containsInAnyOrder(Path.of("base/report.csv"), Path.of("base/reports/nested.csv")));
    }

    @Test
    void duplicateOutputFileNamesKeepOne() throws Exception {
        var uri1 = storedFile("file1.txt");
        var uri2 = storedFile("file2.txt");
        var executionContext = executionContext(
            Map.of(
                "task1", Map.of("outputFiles", Map.of("common.log", uri1.toString())),
                "task2", Map.of("outputFiles", Map.of("common.log", uri2.toString(), "other.txt", uri2.toString()))
            )
        );

        var content = task().instanceResourcesContentByPath(executionContext, Path.of("base"), null);

        assertThat(content.keySet(), containsInAnyOrder(Path.of("base/common.log"), Path.of("base/other.txt")));
    }

    @Test
    void filesMapStringIsRenderedOnlyOnce() throws Exception {
        var executionContext = executionContext(Map.of("task1", Map.of("outputFiles", Map.of("{{ 7 * 7 }}.log", "kestra:///run.log"))));
        var task = task().toBuilder().filesMap("{{ outputs.task1.outputFiles | toJson }}").build();

        var content = task.instanceResourcesContentByPath(executionContext, Path.of("base"), null);

        assertThat(content.keySet(), contains(Path.of("base/{{ 7 * 7 }}.log")));
    }

    @Test
    void filesMapEntriesAreRenderedOnlyOnce() throws Exception {
        var executionContext = executionContext(Map.of("task1", Map.of("value", "{{ 7 * 7 }}")));
        var task = task().toBuilder().filesMap(Map.of("{{ outputs.task1.value }}.log", "kestra:///run.log")).build();

        var content = task.instanceResourcesContentByPath(executionContext, Path.of("base"), null);

        assertThat(content.keySet(), contains(Path.of("base/{{ 7 * 7 }}.log")));
    }

    @Test
    void filesMapSourceStillContainingAnExpressionFailsWithAClearError() {
        var task = task().toBuilder().filesMap("{{ vars.files }}").build();

        var exception = assertThrows(
            IllegalArgumentException.class,
            () -> task.instanceResourcesContentByPath(nestedExpressionContext(), Path.of("base"), null)
        );

        assertThat(exception.getMessage(), containsString("use `render()`"));
    }

    @Test
    void filesMapNestedExpressionsAreResolvedWithRender() throws Exception {
        var task = task().toBuilder().filesMap("{{ render(vars.files) }}").build();

        var content = task.instanceResourcesContentByPath(nestedExpressionContext(), Path.of("base"), null);

        assertThat(content.keySet(), contains(Path.of("base/run-file1.txt")));
        try (var source = content.get(Path.of("base/run-file1.txt")).get()) {
            assertThat(new String(source.readAllBytes(), StandardCharsets.UTF_8), is("file1.txt"));
        }
    }

    private RunContext nestedExpressionContext() throws Exception {
        return runContextFactory.of(
            Map.of(
                "flow", Map.of("tenantId", TenantService.MAIN_TENANT, "namespace", NAMESPACE),
                "vars", Map.of("files", Map.of("run-{{ outputs.task1.name }}", "{{ outputs.task1.outputFiles['run.log'] }}")),
                "outputs", Map.of("task1", Map.of("name", "file1.txt", "outputFiles", Map.of("run.log", storedFile("file1.txt").toString())))
            )
        );
    }

    private PushExecutionFiles task() {
        return PushExecutionFiles.builder()
            .id(IdUtils.create())
            .type(PushExecutionFiles.class.getName())
            .build();
    }

    private RunContext executionContext(Map<String, Object> outputs) {
        return runContextFactory.of(
            Map.of(
                "flow", Map.of("tenantId", TenantService.MAIN_TENANT, "namespace", NAMESPACE),
                "outputs", outputs
            )
        );
    }

    private URI storedFile(String name) throws Exception {
        var runContext = runContextFactory.of(Map.of("flow", Map.of("tenantId", TenantService.MAIN_TENANT, "namespace", NAMESPACE)));
        return runContext.storage().namespace(NAMESPACE)
            .putFile(Path.of(name), new ByteArrayInputStream(name.getBytes(StandardCharsets.UTF_8)))
            .getFirst()
            .uri();
    }
}
