package io.kestra.plugin.git;

import java.io.FileInputStream;
import java.io.InputStream;
import java.net.URI;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.utils.PathMatcherPredicate;
import io.kestra.plugin.git.shared.AbstractPushTask;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;

import static io.kestra.core.utils.Rethrow.throwFunction;
import static io.kestra.core.utils.Rethrow.throwSupplier;

@SuperBuilder(toBuilder = true)
@NoArgsConstructor
@Getter
@Schema(
    title = "Push execution files to Git",
    description = "Stages execution output files from the working directory or storage and pushes them to Git under `gitDirectory` (default `_outputs`). Branch is created if missing; use `dryRun` to only generate the diff."
)
@Plugin(
    examples = {
        @Example(
            title = "Push output files generated from task to Git",
            full = true,
            code = """
                id: push_exec_files
                namespace: company.team

                tasks:
                  - id: generate
                    type: io.kestra.plugin.scripts.python.Script
                    taskRunner:
                      type: io.kestra.plugin.core.runner.Process
                    outputFiles:
                      - report.txt
                    script: |
                      with open("report.txt", "w") as f:
                          f.write("Analysis done")

                  - id: push
                    type: io.kestra.plugin.git.PushExecutionFiles
                    files:
                      - "*.txt"
                    gitDirectory: analytics
                    url: https://github.com/company/data-pipeline
                    username: git_user
                    password: "{{ secret('GITHUB_TOKEN') }}"
                    branch: data-reports
                    commitMessage: "Add CSV and JSON reports {{ now() }}"
                """
        ),
        @Example(
            title = "Push and rename execution outputs using filesMap",
            full = true,
            code = """
                id: push_with_map
                namespace: company.logs

                tasks:
                  - id: generate
                    type: io.kestra.plugin.scripts.shell.Script
                    outputFiles:
                      - "run.log"
                    script: |
                      echo "Run completed at $(date)" > run.log

                  - id: push
                    type: io.kestra.plugin.git.PushExecutionFiles
                    filesMap:
                      "run-{{ execution.id }}.log": "{{ outputs.generate.outputFiles['run.log'] }}"
                    gitDirectory: logs
                    url: https://github.com/company/log-archive
                    username: git_user
                    password: "{{ secret('GITHUB_TOKEN') }}"
                    branch: logs
                    commitMessage: "Archive log for run {{ execution.id }}"
                """
        )
    }
)
public class PushExecutionFiles extends AbstractPushTask<PushExecutionFiles.Output> {
    @Schema(
        title = "Branch to push files",
        description = "Defaults to `main`; created if absent."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<String> branch = Property.ofValue("main");

    @Schema(
        title = "Destination directory",
        description = "Relative path inside the repository; defaults to `_outputs`."
    )
    @Builder.Default
    @PluginProperty(group = "destination")
    private Property<String> gitDirectory = Property.ofValue("_outputs");

    @Schema(
        title = "Glob pattern(s) for execution files",
        description = """
            Matches files relative to the execution working directory. When none match, the patterns are matched against the `outputFiles` of previous tasks.
            """
    )
    @PluginProperty(group = "deprecated")
    private Object files;

    @Schema(
        title = "Explicit file map",
        description = "Map of destination filename to source file URI (string or JSON map). Useful for wiring outputFiles from other tasks. Rendered once: if the map comes from a variable that itself contains expressions, use `{{ render(vars.files) }}`.",
        anyOf = { Map.class, String.class }
    )
    @PluginProperty(group = "source")
    private Object filesMap;

    @Schema(
        title = "Fail when no files are found",
        description = "If true, raises an error when nothing matches `files` or `filesMap`; default false logs a warning and skips."
    )
    @Builder.Default
    @PluginProperty(group = "reliability")
    private Property<Boolean> errorOnMissing = Property.ofValue(false);

    @Schema(
        title = "Git commit message"
    )
    @Override
    public Property<String> getCommitMessage() {
        return Optional.ofNullable(this.commitMessage).orElse(Property.ofExpression("Add files from execution {{ execution.id }}"));
    }

    @Override
    public Object globs() {
        return this.files;
    }

    @Override
    public Property<String> fetchedNamespace() {
        return Property.ofExpression("{{ flow.namespace }}");
    }

    @Override
    @SuppressWarnings("unchecked")
    protected Map<Path, Supplier<InputStream>> instanceResourcesContentByPath(RunContext runContext, Path baseDirectory, List<String> globs) throws Exception {
        Map<Path, Supplier<InputStream>> contentByPath;

        if (filesMap != null) {
            var rFilesMap = filesMap instanceof String stringValue
                ? JacksonMapper.toMap(runContext.render(stringValue))
                : runContext.render((Map<String, Object>) filesMap);

            for (var entry : rFilesMap.entrySet()) {
                if (entry.getValue() instanceof String source && source.contains("{{")) {
                    throw new IllegalArgumentException(
                        "The `filesMap` source for '%s' still contains an expression after rendering: %s. `filesMap` is rendered once, use `render()` to render nested expressions, for example `{{ render(vars.files) }}`."
                            .formatted(entry.getKey(), source)
                    );
                }
            }

            contentByPath = rFilesMap.entrySet().stream().collect(
                Collectors.toMap(
                    e -> baseDirectory.resolve(e.getKey()),
                    throwFunction(e -> throwSupplier(() ->
                    {
                        URI sourceFileURI = URI.create((String) e.getValue());
                        return runContext.storage().getFile(sourceFileURI);
                    }))
                )
            );
        } else if (globs != null && !globs.isEmpty()) {
            Predicate<Path> matcher = PathMatcherPredicate.matches(globs);
            List<Path> localMatches = runContext.workingDir().findAllFilesMatching(globs)
                .stream()
                .filter(matcher)
                .toList();

            if (!localMatches.isEmpty()) {
                contentByPath = localMatches.stream().collect(
                    Collectors.toMap(
                        path -> baseDirectory.resolve(path.toString()),
                        throwFunction(path -> throwSupplier(() -> new FileInputStream(path.toFile())))
                    )
                );
            } else {
                Map<String, Object> outputs = (Map<String, Object>) runContext.getVariables().get("outputs");
                if (outputs != null) {
                    contentByPath = outputFilesByPath(
                        runContext,
                        baseDirectory,
                        outputFiles(outputs).filter(e -> matchesOutputFileKey(matcher, e.getKey()))
                    );
                } else {
                    contentByPath = Map.of();
                }
            }
        } else {
            // we collect all outputFiles from all tasks in the execution
            Map<String, Object> outputs = (Map<String, Object>) runContext.getVariables().get("outputs");

            if (outputs != null && !outputs.isEmpty()) {
                contentByPath = outputFilesByPath(runContext, baseDirectory, outputFiles(outputs));

                runContext.logger().info("No files or filesMap provided - pushing all execution output files instead.");
            } else {
                Boolean failIfMissing = runContext.render(this.errorOnMissing).as(Boolean.class).orElse(false);
                if (failIfMissing) {
                    throw new IllegalArgumentException("No output files found in this execution.");
                } else {
                    runContext.logger().warn("No files, filesMap, or outputFiles found - skipping push.");
                    return Map.of();
                }
            }
        }

        if (contentByPath.isEmpty()) {
            var failIfMissing = runContext.render(this.errorOnMissing).as(Boolean.class).orElse(false);
            if (failIfMissing) {
                throw new IllegalArgumentException("No files matched the provided patterns: " + globs);
            }
        }

        return contentByPath;
    }

    @SuppressWarnings("unchecked")
    private static Stream<Map.Entry<String, Object>> outputFiles(Map<String, Object> outputs) {
        return outputs.values().stream()
            .filter(v -> v instanceof Map && ((Map<?, ?>) v).get("outputFiles") instanceof Map)
            .flatMap(v -> ((Map<String, Object>) ((Map<?, ?>) v).get("outputFiles")).entrySet().stream());
    }

    // `*.csv` matches the raw key, `**/` globs the rooted one, and the file name keeps nested keys matching like before
    private static boolean matchesOutputFileKey(Predicate<Path> matcher, String key) {
        var path = Path.of(key);
        return matcher.test(path) || matcher.test(Path.of("/", key)) || (path.getFileName() != null && matcher.test(path.getFileName()));
    }

    private static Map<Path, Supplier<InputStream>> outputFilesByPath(RunContext runContext, Path baseDirectory, Stream<Map.Entry<String, Object>> outputFiles) throws Exception {
        var contentByPath = new LinkedHashMap<Path, Supplier<InputStream>>();
        for (var e : outputFiles.toList()) {
            var content = throwSupplier(() -> runContext.storage().getFile(URI.create((String) e.getValue())));
            if (contentByPath.put(baseDirectory.resolve(e.getKey()), content) != null) {
                runContext.logger().warn("Several tasks output a file named '{}', only one of them is pushed", e.getKey());
            }
        }
        return contentByPath;
    }

    @Override
    protected Output output(AbstractPushTask.Output pushOutput, URI diffFileStorageUri) {
        return Output.builder()
            .commitId(pushOutput.getCommitId())
            .commitURL(pushOutput.getCommitURL())
            .files(diffFileStorageUri)
            .build();
    }

    @SuperBuilder
    @Getter
    public static class Output extends AbstractPushTask.Output {
        @Schema(
            title = "A file containing all changes pushed (or not in case of dry run) to Git"
        )
        private URI files;

        @Override
        public URI diffFileUri() {
            return this.files;
        }
    }
}
