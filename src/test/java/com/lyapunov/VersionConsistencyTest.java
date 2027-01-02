package com.lyapunov;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Guards against release-version drift: the Maven version in {@code pom.xml} is the
 * single source of truth, the frontend package/lockfile and the Kubernetes workload
 * images must mirror it, and active operator documentation must resolve the shaded
 * jar and distribution archives with version-agnostic globs instead of pinning a
 * concrete release version in command snippets.
 */
class VersionConsistencyTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Pattern PINNED_ARTIFACT = Pattern.compile(
        "lyapunov-\\d+\\.\\d+\\.\\d+-(all\\.jar|bin\\.zip|bin\\.tar\\.gz)"
    );
    private static final Pattern WORKLOAD_IMAGE = Pattern.compile(
        "lyapunov/lyapunov:(\\d+\\.\\d+\\.\\d+)"
    );

    @Test
    void mavenAndFrontendVersionsMatch() throws Exception {
        String pomVersion = projectVersion();

        JsonNode packageJson = JSON.readTree(
            Files.readString(projectRoot().resolve("frontend/package.json"), StandardCharsets.UTF_8)
        );
        assertEquals(pomVersion, packageJson.path("version").asText(),
            "frontend/package.json version must match pom.xml");

        JsonNode packageLock = JSON.readTree(
            Files.readString(projectRoot().resolve("frontend/package-lock.json"), StandardCharsets.UTF_8)
        );
        assertEquals(pomVersion, packageLock.path("version").asText(),
            "frontend/package-lock.json version must match pom.xml");
        assertEquals(pomVersion,
            packageLock.path("packages").path("").path("version").asText(),
            "frontend/package-lock.json root package version must match pom.xml");
    }

    @Test
    void activeDocsDoNotPinShadedJarOrArchiveVersions() throws Exception {
        List<Path> docs = new ArrayList<>();
        docs.add(projectRoot().resolve("README.md"));
        try (Stream<Path> stream = Files.list(projectRoot().resolve("docs"))) {
            stream.filter(path -> path.getFileName().toString().endsWith(".md"))
                // CHANGELOG.md is a historical record; past releases keep their versions.
                .filter(path -> !path.getFileName().toString().equals("CHANGELOG.md"))
                .forEach(docs::add);
        }

        List<String> violations = new ArrayList<>();
        for (Path doc : docs) {
            List<String> lines = Files.readAllLines(doc, StandardCharsets.UTF_8);
            for (int index = 0; index < lines.size(); index++) {
                if (PINNED_ARTIFACT.matcher(lines.get(index)).find()) {
                    violations.add(projectRoot().relativize(doc) + ":" + (index + 1)
                        + ": " + lines.get(index).trim());
                }
            }
        }
        assertTrue(violations.isEmpty(),
            "Active docs must use version-agnostic artifact globs (for example ls target/*-all.jar), "
                + "not pinned release versions:\n" + String.join("\n", violations));
    }

    @Test
    void kubernetesWorkloadImagesMatchProjectVersion() throws Exception {
        String pomVersion = projectVersion();
        String workloads = Files.readString(
            projectRoot().resolve("deploy/kubernetes/workloads.yaml"), StandardCharsets.UTF_8
        );
        Matcher matcher = WORKLOAD_IMAGE.matcher(workloads);
        List<String> tags = new ArrayList<>();
        while (matcher.find()) {
            tags.add(matcher.group(1));
        }
        assertFalse(tags.isEmpty(), "Expected lyapunov/lyapunov image tags in workloads.yaml");
        assertEquals(
            List.of(), tags.stream().filter(tag -> !tag.equals(pomVersion)).toList(),
            "Every workload image tag must match pom.xml version " + pomVersion
        );
    }

    @Test
    void bundledDemoComposeUsesPublishedImageWithoutBuild() throws Exception {
        String pomVersion = projectVersion();
        String source = Files.readString(
            projectRoot().resolve("src/main/resources/demo/docker-compose.yml"),
            StandardCharsets.UTF_8
        );

        assertTrue(
            source.contains("ghcr.io/bagichethan-decode/lyapunov:${project.version}"),
            "bundled compose must reference the single-sourced Maven-filtered image version"
        );
        Matcher images = Pattern.compile(
            "ghcr\\.io/bagichethan-decode/lyapunov:").matcher(source);
        int imageCount = 0;
        while (images.find()) {
            imageCount++;
        }
        assertEquals(3, imageCount,
            "reliability-api, worker and consumer must all use the published image");
        assertFalse(source.contains("build:"),
            "bundled compose must not build locally");

        Matcher ports = Pattern.compile("\"(\\d+\\.\\d+\\.\\d+\\.\\d+):\\d+:")
            .matcher(source);
        List<String> binds = new ArrayList<>();
        while (ports.find()) {
            binds.add(ports.group(1));
        }
        assertFalse(binds.isEmpty(), "expected published ports in bundled compose");
        assertEquals(List.of(), binds.stream().filter(bind -> !bind.equals("127.0.0.1")).toList(),
            "all bundled compose host ports must bind to 127.0.0.1");

        for (String service : List.of("postgres", "kafka", "reliability-api", "worker", "consumer")) {
            assertTrue(source.contains("\n  " + service + ":"),
                "bundled compose is missing service " + service);
        }

        assertTrue(source.contains("LYAPUNOV_CONSUMER_DEMO_POISON: \"true\""),
            "bundled demo compose must enable the poison demo gate for its consumer");
        String rootCompose = Files.readString(
            projectRoot().resolve("docker-compose.yml"), StandardCharsets.UTF_8);
        assertTrue(rootCompose.contains("LYAPUNOV_CONSUMER_DEMO_POISON: \"true\""),
            "checkout demo compose must enable the poison demo gate for its consumer");

        Path filtered = projectRoot().resolve("target/classes/demo/docker-compose.yml");
        assertTrue(Files.isRegularFile(filtered),
            "Maven-filtered bundled compose missing under target/classes (run via Maven lifecycle)");
        String filteredText = Files.readString(filtered, StandardCharsets.UTF_8);
        assertTrue(filteredText.contains("ghcr.io/bagichethan-decode/lyapunov:" + pomVersion),
            "filtered bundled compose must carry the pom.xml version " + pomVersion);
        assertFalse(filteredText.contains("${project.version}"),
            "filtered bundled compose must not retain the Maven placeholder");
    }

    private static String projectVersion() throws Exception {
        String pom = Files.readString(projectRoot().resolve("pom.xml"), StandardCharsets.UTF_8);
        Matcher matcher = Pattern.compile(
            "<artifactId>lyapunov</artifactId>\\s*<version>([^<]+)</version>"
        ).matcher(pom);
        assertTrue(matcher.find(), "pom.xml project version not found");
        return matcher.group(1).trim();
    }

    private static Path projectRoot() {
        Path dir = Path.of(System.getProperty("user.dir"));
        for (int depth = 0; depth < 4 && dir != null; depth++) {
            if (Files.exists(dir.resolve("pom.xml"))) {
                return dir;
            }
            dir = dir.getParent();
        }
        return Path.of(System.getProperty("user.dir"));
    }
}
