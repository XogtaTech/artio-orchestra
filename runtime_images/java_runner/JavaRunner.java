import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Entrypoint of the Java runner image. The image has no shell, so this replaces
 * the former entrypoint script: it fetches the job's artifact to
 * ARTIO_ORCHESTRA_ARTIFACT_PATH, then runs it in a child JVM ("java -jar", or
 * "java -cp" when ARTIO_ORCHESTRA_JAVA_MAIN_CLASS is set) with the same
 * arguments and environment, and exits with the child's status.
 */
public final class JavaRunner {
    static final int USAGE = 64;
    static final int FETCH_FAILED = 1;

    private JavaRunner() {
    }

    public static void main(String[] args) throws Exception {
        String artifactRef = System.getenv().getOrDefault("ARTIO_ORCHESTRA_ARTIFACT_REF", "");
        String artifactPathValue = System.getenv().getOrDefault("ARTIO_ORCHESTRA_ARTIFACT_PATH", "");
        Path artifactPath = Paths.get(artifactPathValue.isEmpty() ? "/work/app.jar" : artifactPathValue);

        if (artifactRef.isEmpty()) {
            System.err.println("ARTIO_ORCHESTRA_ARTIFACT_REF is required");
            System.exit(USAGE);
        }
        try {
            fetch(artifactRef, artifactPath);
        } catch (UnsupportedReference e) {
            System.err.println("unsupported ARTIO_ORCHESTRA_ARTIFACT_REF: " + artifactRef);
            System.exit(USAGE);
        } catch (IOException e) {
            System.err.println("could not fetch " + artifactRef + ": " + e.getMessage());
            System.exit(FETCH_FAILED);
        }
        System.exit(run(command(artifactPath, args)));
    }

    static final class UnsupportedReference extends Exception {
        private static final long serialVersionUID = 1L;
    }

    static void fetch(String ref, Path target) throws IOException, UnsupportedReference, InterruptedException {
        if (ref.startsWith("https://") || ref.startsWith("http://")) {
            download(URI.create(ref), target);
        } else if (ref.startsWith("file://")) {
            copy(Paths.get(ref.substring("file://".length())), target);
        } else if (ref.startsWith("/") || ref.startsWith("./") || ref.startsWith("../")) {
            Path source = Paths.get(ref);
            if (!source.toString().equals(target.toString())) {
                copy(source, target);
            }
        } else {
            throw new UnsupportedReference();
        }
    }

    // The job declares the URL; redirects are followed except from HTTPS to HTTP.
    static void download(URI uri, Path target) throws IOException, InterruptedException {
        HttpClient client = HttpClient.newBuilder()
                .followRedirects(HttpClient.Redirect.NORMAL)
                .connectTimeout(Duration.ofSeconds(30))
                .build();
        HttpResponse<InputStream> response = client.send(
                HttpRequest.newBuilder(uri).GET().build(), HttpResponse.BodyHandlers.ofInputStream());
        try (InputStream body = response.body()) {
            if (response.statusCode() / 100 != 2) {
                throw new IOException("HTTP " + response.statusCode());
            }
            Files.copy(body, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    static void copy(Path source, Path target) throws IOException {
        Files.copy(source, target, StandardCopyOption.REPLACE_EXISTING);
    }

    static List<String> command(Path artifactPath, String[] args) {
        String java = ProcessHandle.current().info().command().orElse("java");
        List<String> command = new ArrayList<>();
        command.add(java);
        String mainClass = System.getenv().getOrDefault("ARTIO_ORCHESTRA_JAVA_MAIN_CLASS", "");
        if (!mainClass.isEmpty()) {
            String classpath = System.getenv().getOrDefault("ARTIO_ORCHESTRA_JAVA_CLASSPATH", "");
            command.add("-cp");
            command.add(classpath.isEmpty() ? artifactPath.toString() : classpath);
            command.add(mainClass);
        } else {
            command.add("-jar");
            command.add(artifactPath.toString());
        }
        command.addAll(List.of(args));
        return command;
    }

    // The child shares stdin, stdout and stderr. A SIGTERM to this JVM is
    // passed on to the child, and this JVM waits for it before exiting.
    static int run(List<String> command) throws IOException, InterruptedException {
        // An argv list, no shell: this JVM's own java binary, then -jar or -cp with
        // the artifact the job declares, and the job's arguments, as the former
        // entrypoint script ran them.
        // nosemgrep: java.lang.security.audit.command-injection-process-builder.command-injection-process-builder
        Process child = new ProcessBuilder(command).inheritIO().start();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            if (child.isAlive()) {
                child.destroy();
                try {
                    child.waitFor();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }));
        return child.waitFor();
    }
}
