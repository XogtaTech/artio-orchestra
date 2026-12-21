import java.io.IOException;
import java.io.InputStream;
import java.net.Authenticator;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.PasswordAuthentication;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.SocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.net.UnknownHostException;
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
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Entrypoint of the Java runner image. The image has no shell, so this replaces
 * the former entrypoint script: it fetches the job's artifact to
 * ARTIO_ORCHESTRA_ARTIFACT_PATH, then runs it in a child JVM ("java -jar", or
 * "java -cp" when ARTIO_ORCHESTRA_JAVA_MAIN_CLASS is set) with the same
 * arguments and environment, and exits with the child's status.
 *
 * <p>The site's egress proxy is honoured by the estate's one proxy rule
 * (ProxyRule; artio-ingest docs/PROXY.md and its shared test vectors):
 * HTTPS_PROXY, HTTP_PROXY and NO_PROXY, each upper case first. The runner's
 * own download follows the rule exactly (a ProxySelector); the job's JVM gets
 * https.proxyHost/https.proxyPort, http.proxyHost/http.proxyPort and
 * http.nonProxyHosts, unless it sets them itself (an explicit -D wins, and a
 * disagreement is warned about). A NO_PROXY entry http.nonProxyHosts cannot
 * express (a port, an IPv6 network, an IPv4 network off an octet boundary) is
 * never widened there: the job's JVM proxies it, and the warning says so.
 * Loopback, link-local/metadata and the Kubernetes API are always direct. A
 * proxy in use is warned about once, its credentials never printed and never
 * passed to the job's JVM. A variable that is not usable stops the runner
 * (exit 64), naming it.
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

    /** The proxy URL schemes the JVM reaches a proxy over: its HTTP proxy is
     * reached in clear (no TLS to the proxy), and SOCKS is another mechanism. */
    static final List<String> PROXY_SCHEMES = List.of("http");

    /** One proxy URL. */
    static final class ProxyUrl {
        final String variable;
        final String scheme;
        final String host;
        final int port;
        final String user;
        final String password;

        ProxyUrl(String variable, String scheme, String host, int port, String user, String password) {
            this.variable = variable;
            this.scheme = scheme;
            this.host = host;
            this.port = port;
            this.user = user;
            this.password = password;
        }

        /** host:port, an IPv6 host in brackets. */
        String hostPort() {
            return (host.contains(":") ? "[" + host + "]" : host) + ":" + port;
        }

        /** scheme://host:port, credentials left out. */
        String canonical() {
            return scheme + "://" + hostPort();
        }

        /** As a log line or a record shows it: credentials as REDACTED. */
        String redacted() {
            return scheme + "://" + (user != null ? "REDACTED@" : "") + hostPort();
        }

        @Override
        public String toString() {
            return redacted();
        }
    }

    /** One NO_PROXY entry: "*", a network (an address is a /32 or /128), or a
     * name (itself and the names under it, or only the names under it). */
    static final class NoProxyEntry {
        final String raw;
        final boolean all;
        final byte[] network;
        final int prefix;
        final String suffix;
        final boolean matchHost;
        final String port;

        NoProxyEntry(String raw, boolean all, byte[] network, int prefix, String suffix, boolean matchHost,
                String port) {
            this.raw = raw;
            this.all = all;
            this.network = network;
            this.prefix = prefix;
            this.suffix = suffix;
            this.matchHost = matchHost;
            this.port = port;
        }

        boolean matches(String host, String destinationPort, byte[] ip) {
            if (all) {
                return true;
            }
            if (!port.isEmpty() && !port.equals(destinationPort)) {
                return false;
            }
            if (network != null) {
                return ip != null && inNetwork(ip, network, prefix);
            }
            if (ip != null) {
                return false; // a name never matches an address
            }
            return host.endsWith(suffix) || (matchHost && host.equals(suffix.substring(1)));
        }
    }

    /**
     * The estate's one proxy rule, artio-ingest's docs/PROXY.md, as the JVM
     * runtime reads it; docs/proxy-conformance.json is its test vectors.
     * https and wss destinations use HTTPS_PROXY, http and ws HTTP_PROXY
     * (never the other way round; ALL_PROXY is not read). Each variable is
     * read upper case first; an empty one is unset; both spellings set and
     * different is refused. A proxy is an http:// URL (a bare host:port is
     * one); its port defaults to 80, never the JVM's https.proxyPort default
     * of 443. NO_PROXY entries: *, a name (itself and its subdomains), .name or
     * *.name (subdomains only), an address, a CIDR, a name or address with
     * :port (the port honoured); a name never matches an address. Loopback,
     * link-local, cloud metadata and the in-cluster Kubernetes API are always
     * direct. A variable that is not usable is refused, naming it and never
     * echoing the value.
     */
    static final class ProxyRule {
        final ProxyUrl https;
        final ProxyUrl http;
        final String noProxyVariable;
        final String noProxyRaw;
        final List<NoProxyEntry> noProxy;
        final String kubernetesHost;

        private ProxyRule(ProxyUrl https, ProxyUrl http, String noProxyVariable, String noProxyRaw,
                List<NoProxyEntry> noProxy, String kubernetesHost) {
            this.https = https;
            this.http = http;
            this.noProxyVariable = noProxyVariable;
            this.noProxyRaw = noProxyRaw;
            this.noProxy = noProxy;
            this.kubernetesHost = kubernetesHost;
        }

        /** The rule from the environment; IllegalArgumentException names a
         * variable that is not usable. */
        static ProxyRule load(Map<String, String> environment) {
            ProxyUrl https = proxyVariable(environment, "HTTPS_PROXY");
            ProxyUrl http = proxyVariable(environment, "HTTP_PROXY");
            String[] noProxy = getenv(environment, "NO_PROXY");
            return new ProxyRule(https, http, noProxy[0], noProxy[1], parseNoProxy(noProxy[0], noProxy[1]),
                    normalHost(environment.getOrDefault("KUBERNETES_SERVICE_HOST", "")));
        }

        /** The proxy as a run records it, or null when there is none. */
        String redacted() {
            String hs = https == null ? null : https.redacted();
            String h = http == null ? null : http.redacted();
            if (hs != null && h != null && !hs.equals(h)) {
                return "https:" + hs + " http:" + h;
            }
            return hs != null ? hs : h;
        }

        /** The proxy a request to uri goes through, or null for direct. */
        ProxyUrl proxyFor(URI uri) {
            if (uri == null || uri.getScheme() == null) {
                return null;
            }
            if (uri.getHost() != null) {
                return proxyFor(uri.getScheme(), uri.getHost(), uri.getPort());
            }
            // A host java.net.URI does not take for a server name (1.2.3,
            // 0251.0376.0251.0376: a label that starts with a digit last) has
            // only a registry authority; the JDK's own selector and its
            // connection take the host from it, and so does the rule.
            String authority = uri.getRawAuthority();
            if (authority == null) {
                return null;
            }
            authority = authority.substring(authority.lastIndexOf('@') + 1);
            String host = authority;
            int port = -1;
            int colon = authority.lastIndexOf(':');
            int close = authority.lastIndexOf(']');
            if (colon > close) {
                host = authority.substring(0, colon);
                String digits = authority.substring(colon + 1);
                if (!digits.isEmpty() && DIGITS.matcher(digits).matches() && digits.length() <= 5) {
                    port = Integer.parseInt(digits);
                } else if (!digits.isEmpty()) {
                    return null;
                }
            }
            if (host.startsWith("[") && host.endsWith("]")) {
                host = host.substring(1, host.length() - 1);
            }
            return proxyFor(uri.getScheme(), host, port);
        }

        ProxyUrl proxyFor(String scheme, String host, int port) {
            String s = scheme.toLowerCase(Locale.ROOT);
            ProxyUrl proxy = null;
            int defaultPort = -1;
            if (s.equals("https") || s.equals("wss")) {
                proxy = https;
                defaultPort = 443;
            } else if (s.equals("http") || s.equals("ws")) {
                proxy = http;
                defaultPort = 80;
            }
            String h = normalHost(host);
            if (proxy == null || h.isEmpty()) {
                return null;
            }
            String p = String.valueOf(port > 0 ? port : defaultPort);
            if (alwaysDirect(h) || bypassed(h, p)) {
                return null;
            }
            return proxy;
        }

        boolean alwaysDirect(String host) {
            String h = normalHost(host);
            if (h.equals("localhost") || h.equals("metadata.google.internal") || h.equals("kubernetes.default")
                    || h.equals("kubernetes.default.svc") || h.endsWith(".localhost")
                    || h.startsWith("kubernetes.default.svc.")) {
                return true;
            }
            byte[] ip = ipBytes(h);
            if (!kubernetesHost.isEmpty()) {
                if (h.equals(kubernetesHost)) {
                    return true;
                }
                byte[] k = ipBytes(kubernetesHost);
                if (k != null && ip != null && Arrays.equals(k, ip)) {
                    return true;
                }
            }
            if (ip == null) {
                // 2852039166, 0xa9fea9fe, 0251.0376.0251.0376, 169.254.43518:
                // not an address to the URL parser, but one to a resolver that
                // reads the host as inet_aton does.
                ip = inetAton(h);
            }
            if (ip == null) {
                return false;
            }
            ip = nat64(ip);
            if (ip.length == 4) {
                return (ip[0] & 0xff) == 127 || ((ip[0] & 0xff) == 169 && (ip[1] & 0xff) == 254);
            }
            return Arrays.equals(ip, LOOPBACK_V6) || inNetwork(ip, LINK_LOCAL_V6, 10)
                    || Arrays.equals(ip, AWS_METADATA_V6) || Arrays.equals(ip, AWS_POD_IDENTITY_V6);
        }

        boolean bypassed(String host, String port) {
            String h = normalHost(host);
            byte[] ip = ipBytes(h);
            for (NoProxyEntry entry : noProxy) {
                if (entry.matches(h, port, ip)) {
                    return true;
                }
            }
            return false;
        }
    }

    private static final Pattern LABEL = Pattern.compile("[a-z0-9_-]+");
    private static final Pattern DIGITS = Pattern.compile("[0-9]+");
    private static final Pattern IPV4 = Pattern.compile("(0|[1-9][0-9]{0,2})(\\.(0|[1-9][0-9]{0,2})){3}");
    private static final Pattern IPV6_TEXT = Pattern.compile("[0-9a-fA-F:.]*:[0-9a-fA-F:.]*");
    // After the patterns: ipBytes uses them.
    private static final byte[] LOOPBACK_V6 = ipBytes("::1");
    private static final byte[] LINK_LOCAL_V6 = ipBytes("fe80::");
    private static final byte[] AWS_METADATA_V6 = ipBytes("fd00:ec2::254");
    private static final byte[] AWS_POD_IDENTITY_V6 = ipBytes("fd00:ec2::23");

    /** One variable, upper case first; an empty one is unset. Both spellings
     * set to different values is refused: tools disagree on which wins. */
    static String[] getenv(Map<String, String> environment, String upper) {
        String lower = upper.toLowerCase(Locale.ROOT);
        String u = environment.getOrDefault(upper, "").strip();
        String l = environment.getOrDefault(lower, "").strip();
        if (!u.isEmpty() && !l.isEmpty() && !u.equals(l)) {
            throw new IllegalArgumentException(upper + " and " + lower
                    + " are both set and differ; set one of them, or both to the same value");
        }
        if (!u.isEmpty()) {
            return new String[] {upper, u};
        }
        if (!l.isEmpty()) {
            return new String[] {lower, l};
        }
        return new String[] {upper, ""};
    }

    static ProxyUrl proxyVariable(Map<String, String> environment, String upper) {
        String[] value = getenv(environment, upper);
        if (value[1].isEmpty()) {
            return null;
        }
        String[] reason = new String[1];
        ProxyUrl proxy = parseProxyUrl(value[0], value[1], reason);
        if (proxy == null) {
            throw new IllegalArgumentException(value[0] + " is not a usable proxy URL (" + reason[0]
                    + "); set it to http://host:port (with credentials, http://user:password@host:port) or unset it");
        }
        return proxy;
    }

    static ProxyUrl parseProxyUrl(String variable, String raw, String[] reason) {
        for (int i = 0; i < raw.length(); i++) {
            if (Character.isWhitespace(raw.charAt(i))) {
                reason[0] = "it contains white space";
                return null;
            }
        }
        String candidate = raw.contains("://") ? raw : "http://" + raw;
        int separator = candidate.indexOf("://");
        String scheme = candidate.substring(0, separator).toLowerCase(Locale.ROOT);
        String rest = candidate.substring(separator + 3);
        if (!PROXY_SCHEMES.contains(scheme)) {
            reason[0] = "a scheme the JVM does not reach a proxy over (" + String.join(", ", PROXY_SCHEMES)
                    + "): the JVM speaks to a proxy in clear, with TLS to the destination inside the tunnel";
            return null;
        }
        if (rest.contains("?") || rest.contains("#")) {
            reason[0] = "a proxy URL has no query or fragment";
            return null;
        }
        int slash = rest.indexOf('/');
        String authority = slash < 0 ? rest : rest.substring(0, slash);
        String path = slash < 0 ? "" : rest.substring(slash);
        String user = null;
        String password = null;
        int at = authority.lastIndexOf('@');
        if (at >= 0) {
            String[] parts = authority.substring(0, at).split(":", 2);
            try {
                user = URLDecoder.decode(parts[0], StandardCharsets.UTF_8);
                password = parts.length > 1 ? URLDecoder.decode(parts[1], StandardCharsets.UTF_8) : "";
            } catch (IllegalArgumentException e) {
                reason[0] = "it does not parse as a URL";
                return null;
            }
            authority = authority.substring(at + 1);
        }
        String host;
        String port = null;
        if (authority.startsWith("[")) {
            int close = authority.indexOf(']');
            if (close < 0) {
                reason[0] = "it does not parse as a URL";
                return null;
            }
            host = authority.substring(1, close);
            String after = authority.substring(close + 1);
            if (!after.isEmpty()) {
                if (!after.startsWith(":")) {
                    reason[0] = "it does not parse as a URL";
                    return null;
                }
                port = after.substring(1);
            }
            byte[] ip = ipBytes(host);
            if (ip == null || ip.length != 16 || host.contains("%")) {
                reason[0] = "it does not parse as a URL";
                return null;
            }
        } else {
            int colon = authority.lastIndexOf(':');
            host = colon < 0 ? authority : authority.substring(0, colon);
            port = colon < 0 ? null : authority.substring(colon + 1);
            if (host.contains(":")) {
                reason[0] = "it does not parse as a URL";
                return null;
            }
        }
        if (host.isEmpty()) {
            reason[0] = "it names no host";
            return null;
        }
        int portNumber = 80;
        if (port != null) {
            if (port.isEmpty()) {
                reason[0] = "the port is empty";
                return null;
            }
            if (!DIGITS.matcher(port).matches() || port.length() > 5 || Integer.parseInt(port) < 1
                    || Integer.parseInt(port) > 65535) {
                reason[0] = "the port is not a number from 1 to 65535";
                return null;
            }
            portNumber = Integer.parseInt(port);
        }
        if (!path.isEmpty() && !path.equals("/")) {
            reason[0] = "a proxy URL has no path";
            return null;
        }
        return new ProxyUrl(variable, scheme, host.toLowerCase(Locale.ROOT), portNumber, user, password);
    }

    static List<NoProxyEntry> parseNoProxy(String variable, String raw) {
        List<NoProxyEntry> entries = new ArrayList<>();
        if (raw.isEmpty()) {
            return entries;
        }
        String[] parts = raw.split(",", -1);
        for (int i = 0; i < parts.length; i++) {
            String p = parts[i].strip().toLowerCase(Locale.ROOT);
            if (p.isEmpty()) {
                continue;
            }
            if (p.equals("*")) {
                entries.add(new NoProxyEntry(p, true, null, 0, "", false, ""));
                continue;
            }
            String[] reason = new String[1];
            NoProxyEntry entry = parseNoProxyEntry(p, reason);
            if (entry == null) {
                throw new IllegalArgumentException(variable + " entry " + (i + 1) + " of " + parts.length
                        + " is not usable (" + reason[0] + "); an entry is *, a name, .name, *.name, an IP address "
                        + "or a CIDR, a name or address optionally with :port; fix or remove it");
            }
            entries.add(entry);
        }
        return entries;
    }

    static NoProxyEntry parseNoProxyEntry(String p, String[] reason) {
        if (p.contains("/")) {
            String[] cidr = p.split("/", 2);
            byte[] ip = cidr[0].contains("%") ? null : ipBytes(cidr[0]);
            int bits = -1;
            if (DIGITS.matcher(cidr[1]).matches() && cidr[1].length() <= 3) {
                bits = Integer.parseInt(cidr[1]);
            }
            if (ip == null || bits < 0 || bits > ip.length * 8) {
                reason[0] = "a / that is not a CIDR (an entry is not a URL or a path)";
                return null;
            }
            return new NoProxyEntry(p, false, mask(ip, bits), bits, "", false, "");
        }
        for (int i = 0; i < p.length(); i++) {
            char c = p.charAt(i);
            if (Character.isWhitespace(c) || c == '@' || c == '?' || c == '#') {
                reason[0] = "white space or a character a host name does not have";
                return null;
            }
        }
        byte[] ip = ipBytes(p);
        if (ip != null) {
            return new NoProxyEntry(p, false, ip, ip.length * 8, "", false, "");
        }
        String host = p;
        String port = "";
        if (p.startsWith("[")) {
            int close = p.indexOf(']');
            if (close < 0) {
                reason[0] = "an unclosed [";
                return null;
            }
            host = p.substring(1, close);
            String rest = p.substring(close + 1);
            if (!rest.isEmpty()) {
                if (!rest.startsWith(":")) {
                    reason[0] = "brackets around something that is not an IPv6 address";
                    return null;
                }
                port = entryPort(rest.substring(1), reason);
                if (port == null) {
                    return null;
                }
            }
            ip = host.contains("%") ? null : ipBytes(host);
            if (ip == null || ip.length != 16 && !host.contains(":")) {
                reason[0] = "brackets around something that is not an IPv6 address";
                return null;
            }
            return new NoProxyEntry(p, false, ip, ip.length * 8, "", false, port);
        }
        if (p.contains(":")) {
            int colon = p.lastIndexOf(':');
            host = p.substring(0, colon);
            port = entryPort(p.substring(colon + 1), reason);
            if (port == null) {
                return null;
            }
        }
        ip = ipBytes(host);
        if (ip != null) {
            return new NoProxyEntry(p, false, ip, ip.length * 8, "", false, port);
        }
        if (host.endsWith(".")) {
            host = host.substring(0, host.length() - 1);
        }
        boolean matchHost = true;
        if (host.startsWith("*.")) {
            host = host.substring(2);
            matchHost = false;
        } else if (host.startsWith(".")) {
            host = host.substring(1);
            matchHost = false;
        }
        String why = nameReason(host);
        if (why != null) {
            reason[0] = why;
            return null;
        }
        return new NoProxyEntry(p, false, null, 0, "." + host, matchHost, port);
    }

    static String entryPort(String s, String[] reason) {
        if (s.isEmpty()) {
            reason[0] = "an empty port";
            return null;
        }
        if (!DIGITS.matcher(s).matches()) {
            reason[0] = "a port that is not a number";
            return null;
        }
        String trimmed = s.replaceFirst("^0+(?=.)", "");
        if (trimmed.length() > 5 || Integer.parseInt(trimmed) < 1 || Integer.parseInt(trimmed) > 65535) {
            reason[0] = "a port outside 1 to 65535";
            return null;
        }
        return String.valueOf(Integer.parseInt(trimmed));
    }

    static String nameReason(String name) {
        if (name.isEmpty()) {
            return "no host";
        }
        String[] labels = name.split("\\.", -1);
        for (String label : labels) {
            if (label.isEmpty()) {
                return "an empty label";
            }
            if (!LABEL.matcher(label).matches()) {
                return label.contains("*") ? "a * that is not a leading *." : "a character a host name does not have";
            }
        }
        if (DIGITS.matcher(labels[labels.length - 1]).matches()) {
            return "a partial IP address (use a CIDR)";
        }
        return null;
    }

    /** host lower case, without brackets or a trailing dot. */
    static String normalHost(String host) {
        String h = host.strip().toLowerCase(Locale.ROOT);
        if (h.startsWith("[") && h.endsWith("]")) {
            h = h.substring(1, h.length() - 1);
        }
        return h.endsWith(".") ? h.substring(0, h.length() - 1) : h;
    }

    /** The address a literal names (4 bytes for IPv4 and IPv4-mapped IPv6,
     * 16 for IPv6; any zone dropped), or null for a name. Never resolves. */
    private static final byte[] NAT64_PREFIX = ipBytes("64:ff9b::");
    private static final Pattern ATON_PART = Pattern.compile("0[xX][0-9a-fA-F]+|0[0-7]*|[1-9][0-9]*");

    /** The IPv4 address an address in the NAT64 prefix 64:ff9b::/96 embeds;
     * any other address as it is. */
    static byte[] nat64(byte[] ip) {
        if (ip.length == 16 && inNetwork(ip, NAT64_PREFIX, 96)) {
            return Arrays.copyOfRange(ip, 12, 16);
        }
        return ip;
    }

    /** host as inet_aton reads it: one to four parts, each decimal, 0x hex or
     * 0-led octal, the last filling the remaining bytes; null for a name. */
    static byte[] inetAton(String host) {
        String[] parts = host.split("\\.", -1);
        if (parts.length > 4) {
            return null;
        }
        java.math.BigInteger[] values = new java.math.BigInteger[parts.length];
        for (int i = 0; i < parts.length; i++) {
            String p = parts[i];
            if (!ATON_PART.matcher(p).matches()) {
                return null;
            }
            if (p.length() > 2 && (p.charAt(1) == 'x' || p.charAt(1) == 'X')) {
                values[i] = new java.math.BigInteger(p.substring(2), 16);
            } else if (p.length() > 1 && p.charAt(0) == '0') {
                values[i] = new java.math.BigInteger(p.substring(1), 8);
            } else {
                values[i] = new java.math.BigInteger(p);
            }
        }
        java.math.BigInteger octet = java.math.BigInteger.valueOf(0xff);
        long n = 0;
        for (int i = 0; i < values.length - 1; i++) {
            if (values[i].compareTo(octet) > 0) {
                return null;
            }
            n |= values[i].longValue() << (8 * (3 - i));
        }
        java.math.BigInteger last = values[values.length - 1];
        if (last.compareTo(java.math.BigInteger.ONE.shiftLeft(8 * (5 - values.length))) >= 0) {
            return null;
        }
        n |= last.longValue();
        return new byte[] {(byte) (n >> 24), (byte) (n >> 16), (byte) (n >> 8), (byte) n};
    }

    static byte[] ipBytes(String text) {
        String s = text;
        int zone = s.indexOf('%');
        if (zone >= 0) {
            s = s.substring(0, zone);
        }
        if (IPV4.matcher(s).matches()) {
            byte[] out = new byte[4];
            String[] octets = s.split("\\.");
            for (int i = 0; i < 4; i++) {
                int value = Integer.parseInt(octets[i]);
                if (value > 255) {
                    return null;
                }
                out[i] = (byte) value;
            }
            return out;
        }
        if (!IPV6_TEXT.matcher(s).matches()) {
            return null;
        }
        try {
            // A text with a colon is only ever parsed as an IPv6 literal: no lookup.
            return InetAddress.getByName(s).getAddress();
        } catch (UnknownHostException e) {
            return null;
        }
    }

    static byte[] mask(byte[] ip, int bits) {
        byte[] out = ip.clone();
        for (int i = 0; i < out.length; i++) {
            int keep = Math.max(0, Math.min(8, bits - i * 8));
            out[i] = (byte) (out[i] & (0xff << (8 - keep)));
        }
        return out;
    }

    static boolean inNetwork(byte[] ip, byte[] network, int bits) {
        return ip.length == network.length && Arrays.equals(mask(ip, bits), mask(network, bits));
    }

    /** An address as text: dotted IPv4, or IPv6 compressed (RFC 5952). */
    static String addressText(byte[] ip) {
        if (ip.length == 4) {
            return (ip[0] & 0xff) + "." + (ip[1] & 0xff) + "." + (ip[2] & 0xff) + "." + (ip[3] & 0xff);
        }
        int[] groups = new int[8];
        for (int i = 0; i < 8; i++) {
            groups[i] = ((ip[2 * i] & 0xff) << 8) | (ip[2 * i + 1] & 0xff);
        }
        int bestStart = -1;
        int bestLength = 1;
        for (int i = 0; i < 8; ) {
            int j = i;
            while (j < 8 && groups[j] == 0) {
                j++;
            }
            if (j - i > bestLength) {
                bestStart = i;
                bestLength = j - i;
            }
            i = j == i ? i + 1 : j;
        }
        StringBuilder text = new StringBuilder();
        for (int i = 0; i < 8; i++) {
            if (i == bestStart) {
                text.append("::");
                i += bestLength - 1;
                continue;
            }
            if (text.length() > 0 && text.charAt(text.length() - 1) != ':') {
                text.append(':');
            }
            text.append(Integer.toHexString(groups[i]));
        }
        return text.toString();
    }

    /** http.nonProxyHosts patterns for what is always direct. The JVM matches
     * the URL's host text against * wildcards (leading or trailing), without
     * case, IPv6 in brackets, and does not drop a trailing dot: a name is
     * listed with and without one, an IPv4 address also IPv4-mapped. The
     * metadata and loopback addresses are also listed as the JDK reads other
     * spellings of them (one decimal number, two parts, NAT64, IPv6 in full);
     * inet_aton's hex and octal forms, which the JDK does not read as
     * addresses, cannot be named without matching ordinary names. */
    static final List<String> JVM_ALWAYS_DIRECT = List.of(
            "localhost", "localhost.", "*.localhost", "*.localhost.", "127.*", "[::ffff:127.*", "[::1]",
            "169.254.*", "[::ffff:169.254.*", "[fe8*", "[fe9*", "[fea*", "[feb*", "[fd00:ec2::254]", "[fd00:ec2::23]",
            "[64:ff9b::127.*", "[64:ff9b::7f00:1]", "[64:ff9b::169.254.*", "[64:ff9b::a9fe:*", "[64:ff9b:0:0:0:0:a9fe:*",
            "[fd00:ec2:0:0:0:0:0:254]", "[fd00:ec2:0:0:0:0:0:23]", "2130706433", "2852039166", "169.16689662",
            "2852039170", "169.16689666", "2852039191", "169.16689687",
            "metadata.google.internal", "metadata.google.internal.", "kubernetes.default", "kubernetes.default.",
            "kubernetes.default.svc", "kubernetes.default.svc.", "kubernetes.default.svc.*");

    /** http.nonProxyHosts for the always-direct hosts and NO_PROXY. An entry
     * is mapped only where the JVM then decides exactly as the rule does, and
     * is never widened: an entry with a port, an IPv6 network or an IPv4
     * network off an octet boundary is left out (the JVM proxies it) and
     * named in unmapped, which the warning lists. */
    static String nonProxyHosts(ProxyRule rule, List<String> unmapped) {
        Set<String> hosts = new LinkedHashSet<>(JVM_ALWAYS_DIRECT);
        if (!rule.kubernetesHost.isEmpty()) {
            byte[] ip = ipBytes(rule.kubernetesHost);
            if (ip == null) {
                hosts.add(rule.kubernetesHost);
                hosts.add(rule.kubernetesHost + ".");
            } else if (ip.length == 4) {
                hosts.add(addressText(ip));
                hosts.add("[::ffff:" + addressText(ip) + "]");
            } else {
                hosts.add("[" + addressText(ip) + "]");
            }
        }
        for (NoProxyEntry entry : rule.noProxy) {
            if (entry.all) {
                hosts.add("*");
            } else if (!entry.port.isEmpty()) {
                unmapped.add(entry.raw);
            } else if (entry.network == null) {
                String name = entry.suffix.substring(1);
                if (entry.matchHost) {
                    hosts.add(name);
                    hosts.add(name + ".");
                }
                hosts.add("*." + name);
                hosts.add("*." + name + ".");
            } else if (entry.network.length == 4 && entry.prefix == 32) {
                hosts.add(addressText(entry.network));
                hosts.add("[::ffff:" + addressText(entry.network) + "]");
            } else if (entry.network.length == 4 && entry.prefix % 8 == 0 && entry.prefix >= 8) {
                String[] octets = addressText(entry.network).split("\\.");
                String prefix = String.join(".", Arrays.copyOf(octets, entry.prefix / 8)) + ".*";
                hosts.add(prefix);
                hosts.add("[::ffff:" + prefix);
            } else if (entry.network.length == 16 && entry.prefix == 128) {
                hosts.add("[" + addressText(entry.network) + "]");
            } else {
                unmapped.add(entry.raw);
            }
        }
        return String.join("|", hosts);
    }

    /** The JVM options that hand the rule to a JVM: host and port of each
     * proxy (the port always written) and the bypass list. */
    static List<String> jvmProxyOptions(ProxyRule rule, List<String> unmapped) {
        List<String> options = new ArrayList<>();
        if (rule.https != null) {
            options.add("-Dhttps.proxyHost=" + rule.https.host);
            options.add("-Dhttps.proxyPort=" + rule.https.port);
        }
        if (rule.http != null) {
            options.add("-Dhttp.proxyHost=" + rule.http.host);
            options.add("-Dhttp.proxyPort=" + rule.http.port);
        }
        options.add("-Dhttp.nonProxyHosts=" + nonProxyHosts(rule, unmapped));
        return options;
    }

    /** The runner's own requests: the rule itself, exactly. */
    static final class RuleProxySelector extends ProxySelector {
        private final ProxyRule rule;

        RuleProxySelector(ProxyRule rule) {
            this.rule = rule;
        }

        @Override
        public List<Proxy> select(URI uri) {
            ProxyUrl proxy = rule.proxyFor(uri);
            if (proxy == null) {
                return List.of(Proxy.NO_PROXY);
            }
            return List.of(new Proxy(Proxy.Type.HTTP, InetSocketAddress.createUnresolved(proxy.host, proxy.port)));
        }

        @Override
        public void connectFailed(URI uri, SocketAddress address, IOException error) {
            // Nothing to fall back to: the request fails with its own error.
        }
    }

    /** The selector the runner's own download uses (configureProxy sets it). */
    static ProxySelector runnerProxySelector = ProxySelector.getDefault();

    /** Applies the egress proxy to the runner's own requests and returns the
     * -D options for the job's JVM (empty when there is no proxy or the job
     * sets its own). */
    static List<String> configureProxy(Map<String, String> environment) {
        ProxyRule rule = ProxyRule.load(environment); // a malformed NO_PROXY is refused even without a proxy
        if (rule.redacted() == null) {
            return List.of();
        }
        List<String> unmapped = new ArrayList<>();
        List<String> options = jvmProxyOptions(rule, unmapped);
        boolean explicit = false;
        for (String prefix : new String[] {"https", "http"}) {
            ProxyUrl ours = prefix.equals("https") ? rule.https : rule.http;
            String explicitHost = System.getProperty(prefix + ".proxyHost");
            if (explicitHost == null || explicitHost.isEmpty()) {
                continue;
            }
            explicit = true;
            String explicitPort = System.getProperty(prefix + ".proxyPort", prefix.equals("https") ? "443" : "80");
            if (ours == null || !explicitHost.equals(ours.host) || !explicitPort.equals(String.valueOf(ours.port))) {
                System.err.println("WARNING: -D" + prefix + ".proxyHost/-D" + prefix + ".proxyPort (" + explicitHost
                        + ":" + explicitPort + ") differ from " + (ours == null ? prefix.toUpperCase(Locale.ROOT)
                        + "_PROXY (unset)" : ours.variable + " (" + ours.redacted() + ")")
                        + "; the explicit properties are used");
            }
        }
        // The explicit JVM properties win for the runner's own download too.
        runnerProxySelector = explicit ? ProxySelector.getDefault() : new RuleProxySelector(rule);
        if (rule.https != null && rule.https.user != null || rule.http != null && rule.http.user != null) {
            // Basic authentication to the proxy for the CONNECT tunnel, which
            // the JDK disables by default; the destination never sees it.
            if (System.getProperty("jdk.http.auth.tunneling.disabledSchemes") == null) {
                System.setProperty("jdk.http.auth.tunneling.disabledSchemes", "");
            }
            final ProxyUrl https = rule.https;
            final ProxyUrl http = rule.http;
            Authenticator.setDefault(new Authenticator() {
                @Override
                protected PasswordAuthentication getPasswordAuthentication() {
                    if (getRequestorType() != RequestorType.PROXY) {
                        return null;
                    }
                    for (ProxyUrl proxy : new ProxyUrl[] {https, http}) {
                        if (proxy != null && proxy.user != null && proxy.host.equalsIgnoreCase(getRequestingHost())
                                && proxy.port == getRequestingPort()) {
                            return new PasswordAuthentication(proxy.user, proxy.password.toCharArray());
                        }
                    }
                    return null;
                }
            });
        }
        System.err.println("WARNING: EGRESS PROXY IN USE: the Java runner and the job's JVM connect through the proxy "
                + rule.redacted() + " (NO_PROXY: " + (rule.noProxyRaw.isEmpty() ? "(none)" : rule.noProxyRaw)
                + "). The address actually connected to is chosen by the proxy and cannot be checked by "
                + "Orchestra; TLS is still verified against the destination. Loopback, metadata and the "
                + "Kubernetes API are always direct."
                + (unmapped.isEmpty() ? "" : " NO_PROXY entries the job's JVM cannot express are left to the proxy "
                        + "there (http.nonProxyHosts has no ports or networks; listing them would send other ports "
                        + "or addresses direct): " + String.join(",", unmapped)));
        String jobOptions = environment.getOrDefault("JAVA_TOOL_OPTIONS", "") + " "
                + environment.getOrDefault("JDK_JAVA_OPTIONS", "");
        if (explicit || jobOptions.contains("-Dhttps.proxyHost") || jobOptions.contains("-Dhttp.proxyHost")) {
            return List.of();
        }
        // Hosts, ports and the bypass list only: the proxy's credentials never
        // go on the job's command line.
        return options;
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
                // The proxy rule, as configureProxy set it.
                .proxy(runnerProxySelector);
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
