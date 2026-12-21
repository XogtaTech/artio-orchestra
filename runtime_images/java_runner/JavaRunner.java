import java.io.IOException;
import java.io.InputStream;
import java.net.Authenticator;
import java.net.PasswordAuthentication;
import java.net.ProxySelector;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Entrypoint of the Java runner image. The image has no shell, so this replaces
 * the former entrypoint script: it fetches the job's artifact to
 * ARTIO_ORCHESTRA_ARTIFACT_PATH, then runs it in a child JVM ("java -jar", or
 * "java -cp" when ARTIO_ORCHESTRA_JAVA_MAIN_CLASS is set) with the same
 * arguments and environment, and exits with the child's status.
 *
 * <p>The site's egress proxy is honoured: HTTPS_PROXY/https_proxy and
 * NO_PROXY/no_proxy are mapped onto https.proxyHost, https.proxyPort and
 * http.nonProxyHosts for this JVM and the job's, unless those properties are
 * already set (an explicit -D wins, and a disagreement is warned about).
 * Loopback, link-local/metadata and the Kubernetes API are always direct. A
 * proxy in use is warned about once, its credentials never printed and never
 * passed to the job's JVM. A malformed value stops the runner (exit 64).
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
        List<String> childProxyOptions;
        try {
            childProxyOptions = configureProxy(System.getenv());
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            System.exit(USAGE);
            return;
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
        System.exit(run(command(artifactPath, args, childProxyOptions)));
    }

    /** The site's egress proxy, parsed from HTTPS_PROXY/https_proxy. */
    static final class EgressProxy {
        final String variable;
        final String host;
        final int port;
        final String user;
        final String password;
        final List<String> noProxy;

        EgressProxy(String variable, String host, int port, String user, String password, List<String> noProxy) {
            this.variable = variable;
            this.host = host;
            this.port = port;
            this.user = user;
            this.password = password;
            this.noProxy = noProxy;
        }

        /** host:port, the only form ever printed. */
        String redacted() {
            return (host.contains(":") ? "[" + host + "]" : host) + ":" + port;
        }
    }

    private static String firstSet(Map<String, String> environment, String lower, String upper, String[] name) {
        for (String candidate : new String[] {lower, upper}) {
            String value = environment.getOrDefault(candidate, "").trim();
            if (!value.isEmpty()) {
                name[0] = candidate;
                return value;
            }
        }
        return "";
    }

    /** The proxy from the environment, or null. The message of a malformed
     * value names the variable, never the value (it may hold a password). */
    static EgressProxy egressProxy(Map<String, String> environment) {
        String[] variable = new String[1];
        String raw = firstSet(environment, "https_proxy", "HTTPS_PROXY", variable);
        if (raw.isEmpty()) {
            return null;
        }
        String problem = variable[0] + " must be an http:// proxy URL: http://[user:password@]host[:port]";
        URI uri;
        try {
            uri = new URI(raw);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException(problem);
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(java.util.Locale.ROOT);
        if (scheme.equals("https")) {
            // The JVM speaks plain HTTP CONNECT to a proxy, never TLS.
            throw new IllegalArgumentException(variable[0]
                    + " is an https:// proxy, which the JVM cannot use: name the proxy's http:// CONNECT port");
        }
        if (!scheme.equals("http") || uri.getHost() == null || uri.getHost().isEmpty()) {
            throw new IllegalArgumentException(problem);
        }
        String path = uri.getRawPath();
        if ((path != null && !path.isEmpty() && !path.equals("/")) || uri.getRawQuery() != null
                || uri.getRawFragment() != null) {
            throw new IllegalArgumentException(variable[0] + ": a proxy URL has no path, query or fragment");
        }
        int port = uri.getPort() == -1 ? 80 : uri.getPort();
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException(variable[0] + " has an invalid port");
        }
        String user = null;
        String password = null;
        if (uri.getRawUserInfo() != null) {
            String[] parts = uri.getRawUserInfo().split(":", 2);
            user = URLDecoder.decode(parts[0], StandardCharsets.UTF_8);
            password = parts.length > 1 ? URLDecoder.decode(parts[1], StandardCharsets.UTF_8) : "";
        }
        String host = uri.getHost();
        if (host.startsWith("[") && host.endsWith("]")) {
            host = host.substring(1, host.length() - 1);
        }
        List<String> noProxy = new ArrayList<>();
        String[] noProxyVariable = new String[1];
        for (String entry : firstSet(environment, "no_proxy", "NO_PROXY", noProxyVariable).split("[,\\s]+")) {
            if (!entry.isBlank()) {
                noProxy.add(entry.trim().toLowerCase(java.util.Locale.ROOT));
            }
        }
        return new EgressProxy(variable[0], host, port, user, password, noProxy);
    }

    /** http.nonProxyHosts for NO_PROXY, plus what is always direct. The JVM
     * matches names and * wildcards only: a port in an entry is dropped (that
     * host is direct on every port) and an IPv4 network on an octet boundary
     * becomes a wildcard; other networks are not expressible and are named in
     * the warning. */
    static String nonProxyHosts(List<String> noProxy, Map<String, String> environment, List<String> unmapped) {
        Set<String> hosts = new LinkedHashSet<>(List.of(
                "localhost", "*.localhost", "127.*", "[::1]", "169.254.*", "metadata.google.internal"));
        String kubernetes = environment.getOrDefault("KUBERNETES_SERVICE_HOST", "").trim();
        if (!kubernetes.isEmpty()) {
            hosts.add(kubernetes);
        }
        for (String entry : noProxy) {
            String name = entry;
            if (name.equals("*")) {
                hosts.add("*");
                continue;
            }
            if (name.startsWith("[")) {
                name = name.substring(1, Math.max(1, name.indexOf(']')));
            } else if (name.indexOf(':') == name.lastIndexOf(':') && name.indexOf(':') > 0) {
                name = name.substring(0, name.indexOf(':'));
            }
            if (name.contains("/")) {
                String[] network = name.split("/", 2);
                String[] octets = network[0].split("\\.");
                int bits;
                try {
                    bits = Integer.parseInt(network[1]);
                } catch (NumberFormatException e) {
                    unmapped.add(entry);
                    continue;
                }
                if (octets.length == 4 && bits % 8 == 0 && bits >= 8 && bits <= 32) {
                    StringBuilder wildcard = new StringBuilder();
                    for (int index = 0; index < bits / 8; index++) {
                        wildcard.append(octets[index]).append('.');
                    }
                    hosts.add(bits == 32 ? network[0] : wildcard + "*");
                } else {
                    unmapped.add(entry);
                }
                continue;
            }
            name = name.replaceFirst("^\\*?\\.", "");
            if (!name.isEmpty()) {
                hosts.add(name);
                hosts.add("*." + name);
            }
        }
        return String.join("|", hosts);
    }

    /** Applies the egress proxy to this JVM and returns the -D options for the
     * job's JVM (empty when there is no proxy or the job sets its own). */
    static List<String> configureProxy(Map<String, String> environment) {
        EgressProxy proxy = egressProxy(environment);
        if (proxy == null) {
            return List.of();
        }
        List<String> unmapped = new ArrayList<>();
        String nonProxy = nonProxyHosts(proxy.noProxy, environment, unmapped);
        String explicitHost = System.getProperty("https.proxyHost");
        if (explicitHost != null && !explicitHost.isEmpty()) {
            String explicitPort = System.getProperty("https.proxyPort", "443");
            if (!explicitHost.equals(proxy.host) || !explicitPort.equals(String.valueOf(proxy.port))) {
                System.err.println("WARNING: -Dhttps.proxyHost/-Dhttps.proxyPort (" + explicitHost + ":"
                        + explicitPort + ") differ from " + proxy.variable + " (" + proxy.redacted()
                        + "); the explicit properties are used");
            }
        } else {
            System.setProperty("https.proxyHost", proxy.host);
            System.setProperty("https.proxyPort", String.valueOf(proxy.port));
            if (System.getProperty("http.nonProxyHosts") == null) {
                System.setProperty("http.nonProxyHosts", nonProxy);
            }
        }
        if (proxy.user != null) {
            // Basic authentication to the proxy for the CONNECT tunnel, which
            // the JDK disables by default; the destination never sees it.
            if (System.getProperty("jdk.http.auth.tunneling.disabledSchemes") == null) {
                System.setProperty("jdk.http.auth.tunneling.disabledSchemes", "");
            }
            final String user = proxy.user;
            final char[] password = proxy.password.toCharArray();
            Authenticator.setDefault(new Authenticator() {
                @Override
                protected PasswordAuthentication getPasswordAuthentication() {
                    return getRequestorType() == RequestorType.PROXY
                            ? new PasswordAuthentication(user, password) : null;
                }
            });
        }
        System.err.println("WARNING: EGRESS PROXY IN USE: the Java runner and the job's JVM connect through the proxy "
                + proxy.redacted() + " (from " + proxy.variable + "; NO_PROXY: "
                + (proxy.noProxy.isEmpty() ? "(none)" : String.join(",", proxy.noProxy))
                + "). The address actually connected to is chosen by the proxy and cannot be checked by "
                + "Orchestra; TLS is still verified against the destination. Loopback, metadata and the "
                + "Kubernetes API are always direct."
                + (unmapped.isEmpty() ? "" : " NO_PROXY entries the JVM cannot express (not bypassed): "
                        + String.join(",", unmapped)));
        String jobOptions = environment.getOrDefault("JAVA_TOOL_OPTIONS", "") + " "
                + environment.getOrDefault("JDK_JAVA_OPTIONS", "");
        if (jobOptions.contains("-Dhttps.proxyHost") || (explicitHost != null && !explicitHost.isEmpty())) {
            return List.of();
        }
        // Host, port and bypass list only: the proxy's credentials never go on
        // the job's command line.
        return List.of(
                "-Dhttps.proxyHost=" + proxy.host,
                "-Dhttps.proxyPort=" + proxy.port,
                "-Dhttp.nonProxyHosts=" + nonProxy);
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
        HttpClient.Builder builder = HttpClient.newBuilder()
                .followRedirects(HttpClient.Redirect.NORMAL)
                .connectTimeout(Duration.ofSeconds(30))
                // https.proxyHost/http.nonProxyHosts, as configureProxy set them.
                .proxy(ProxySelector.getDefault());
        if (Authenticator.getDefault() != null) {
            // The proxy's credentials (configureProxy); HttpClient does not use the default by itself.
            builder.authenticator(Authenticator.getDefault());
        }
        HttpClient client = builder.build();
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

    static List<String> command(Path artifactPath, String[] args, List<String> proxyOptions) {
        String java = ProcessHandle.current().info().command().orElse("java");
        List<String> command = new ArrayList<>();
        command.add(java);
        command.addAll(proxyOptions);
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
