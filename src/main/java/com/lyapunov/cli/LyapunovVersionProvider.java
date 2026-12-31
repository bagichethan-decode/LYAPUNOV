package com.lyapunov.cli;

import picocli.CommandLine;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * Supplies the CLI version from Maven-filtered {@code lyapunov-version.properties},
 * keeping {@code lyapunov --version} aligned with the {@code pom.xml} version.
 */
public final class LyapunovVersionProvider implements CommandLine.IVersionProvider {

    @Override
    public String[] getVersion() {
        return new String[] { "LYAPUNOV " + version() };
    }

    public static String version() {
        try (InputStream input = LyapunovVersionProvider.class.getResourceAsStream(
                "/lyapunov-version.properties")) {
            if (input == null) {
                return "dev";
            }
            Properties properties = new Properties();
            properties.load(input);
            String version = properties.getProperty("version");
            return version == null || version.isBlank() ? "dev" : version.trim();
        } catch (IOException failure) {
            return "dev";
        }
    }
}
