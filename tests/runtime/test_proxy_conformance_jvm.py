"""The runners' proxy mappings against docs/proxy-conformance.json, the test
vectors every implementation of the estate's proxy rule passes (artio-ingest
docs/PROXY.md; ci/check.sh keeps the copy equal to artio-ingest's). Both
runners hand the proxy to a JVM, so the JVM's expectations apply: a proxy is
reached over http:// only, and a missing proxy port is 80, never the JVM's
https.proxyPort default of 443.

Three things are checked per case, for each runner:

* the runner's own decision (the Java runner's ProxyRule, which its download
  follows exactly; the Spark runner's EgressProxy, which picks the Hadoop
  connectors' proxy) is the case's: direct, the proxy, or refused naming the
  variable, and the recorded proxy is the case's;
* the -D options handed to the job's JVM, put to the JDK's own
  DefaultProxySelector, decide as the case does. http.nonProxyHosts has no
  ports and no networks, so an entry it cannot express is left out and named
  in the runner's warning: the job's JVM then proxies a destination the rule
  sends direct, and that is the only difference allowed. The other way, a
  destination sent direct that the rule proxies, never is;
* the two runners write the same options.
"""

import base64
import importlib.util
import ipaddress
import json
import shutil
import subprocess
from pathlib import Path
from urllib.parse import urlsplit

import pytest

REPOSITORY_ROOT = Path(__file__).parents[2]
SPEC = json.loads((REPOSITORY_ROOT / "docs" / "proxy-conformance.json").read_text(encoding="utf-8"))
RUNTIME = "jvm"
CASES = SPEC["cases"]

requires_jdk = pytest.mark.skipif(
    shutil.which("javac") is None or shutil.which("java") is None,
    reason="the JVM conformance cases compile JavaRunner and need a JDK (javac and java) on PATH",
)

# Runs each case through JavaRunner.ProxyRule and through the JDK's own
# DefaultProxySelector with the -D options a runner writes. One line per case
# in and out, each field base64: environment (KEY=value lines), URL, and the
# Spark runner's options; out come the rule's decision, its record, the Java
# runner's options, the entries it could not map, and the JDK's decision for
# the Java runner's and the Spark runner's options.
DRIVER = r"""
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class ProxyConformanceDriver {
    static String d(String s) { return new String(Base64.getDecoder().decode(s), StandardCharsets.UTF_8); }
    static String e(String s) { return Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8)); }

    static String jdk(String options, String url) throws Exception {
        for (String key : new String[] {"https.proxyHost", "https.proxyPort", "http.proxyHost", "http.proxyPort",
                "http.nonProxyHosts"}) {
            System.clearProperty(key);
        }
        for (String option : options.split(" ")) {
            if (option.startsWith("-D")) {
                String[] kv = option.substring(2).split("=", 2);
                System.setProperty(kv[0], kv[1]);
            }
        }
        // Java's WebSocket client asks for the https (or http) proxy.
        String scheme = url.substring(0, url.indexOf(':'));
        String u = scheme.equals("wss") ? "https" + url.substring(3)
                : scheme.equals("ws") ? "http" + url.substring(2) : url;
        Proxy proxy = ProxySelector.getDefault().select(new URI(u)).get(0);
        if (proxy.type() == Proxy.Type.DIRECT) {
            return "direct";
        }
        java.net.InetSocketAddress address = (java.net.InetSocketAddress) proxy.address();
        String host = address.getHostString();
        return "proxy http://" + (host.contains(":") ? "[" + host + "]" : host) + ":" + address.getPort();
    }

    public static void main(String[] args) throws Exception {
        StringBuilder out = new StringBuilder();
        for (String line : Files.readAllLines(Paths.get(args[0]), StandardCharsets.UTF_8)) {
            String[] f = line.split("\t", -1);
            Map<String, String> env = new LinkedHashMap<>();
            for (String pair : d(f[0]).split("\n")) {
                if (!pair.isEmpty()) {
                    String[] kv = pair.split("=", 2);
                    env.put(kv[0], kv[1]);
                }
            }
            String url = d(f[1]);
            String sparkOptions = d(f[2]);
            String decision, record = "null", options = "", unmapped = "", javaJdk = "", sparkJdk = "";
            try {
                JavaRunner.ProxyRule rule = JavaRunner.ProxyRule.load(env);
                JavaRunner.ProxyUrl chosen = rule.proxyFor(new URI(url));
                decision = chosen == null ? "direct" : "proxy " + chosen.canonical();
                if (rule.redacted() != null) {
                    record = rule.redacted();
                    List<String> skipped = new ArrayList<>();
                    options = String.join(" ", JavaRunner.jvmProxyOptions(rule, skipped));
                    unmapped = String.join(",", skipped);
                }
                javaJdk = jdk(options, url);
                if (!sparkOptions.isEmpty()) {
                    sparkJdk = jdk(sparkOptions, url);
                }
            } catch (IllegalArgumentException error) {
                decision = "refused " + error.getMessage();
            }
            out.append(String.join("\t", e(decision), e(record), e(options), e(unmapped), e(javaJdk), e(sparkJdk)))
                    .append('\n');
        }
        System.out.print(out);
    }
}
"""


# The cases where the job's JVM proxies a destination the rule sends direct,
# each named in the runner's warning or an IPv6 text the pattern cannot
# anticipate. Anything else differing fails.
JVM_NARROWER = (
    "an IPv6 CIDR entry",
    "host:port matches that port",
    "host:port matches the scheme's default port",
    "host:port covers subdomains on that port",
    "IP:port matches that port",
    "[IPv6]:port matches that port",
    "a leading-zero port is the same port",
    "always direct: KUBERNETES_SERVICE_HOST as IPv6",  # fd12::1 written as [fd12:0::1]
    # An IPv6 address in a spelling the patterns do not list (the full form,
    # the canonical form and the NAT64 forms of the metadata and loopback
    # addresses are listed).
    "always direct, however written: http://[FD00:0EC2::0254]/latest/meta-data/ "
    "(fd00:ec2::254 with leading zeros and upper case)",
    "always direct, however written: http://[fd00:ec2:0::23]/ (fd00:ec2::23 written another way)",
    # inet_aton's hex and octal forms. The patterns match host text and have
    # no "a host made of these digits"; a pattern such as 0* would also send
    # every name that starts with 0 direct. The JDK does not read these forms
    # as addresses (InetAddress refuses them), so only a proxy's resolver
    # could; the decimal forms the JDK does read are listed exactly for the
    # metadata and loopback addresses.
    "always direct, however written: http://0251.0376.0251.0376/latest/meta-data/ (169.254.169.254 in octal parts)",
    "always direct, however written: http://0251.254.0xa9.254/latest/meta-data/ (169.254.169.254 in mixed bases)",
    "always direct, however written: http://0XA9FEA9FE/latest/meta-data/ "
    "(169.254.169.254 as one hex number, upper case)",
    "always direct, however written: http://0xa9.0xfe.0xa9.0xfe/latest/meta-data/ (169.254.169.254 in hex parts)",
    "always direct, however written: http://0xa9fea9fe/latest/meta-data/ (169.254.169.254 as one hex number)",
    "always direct, however written: https://0x7f.1:8200/ (127.0.0.1 in two hex and decimal parts)",
)


# The one case where the job's JVM goes direct and the rule proxies: the
# pattern 169.254.* (which 169.254.0.0/16 needs) also matches the text
# 169.254.65536, which is not an address (its last part overflows) and so, to
# the rule, a name. A name whose last label is all digits is not one DNS can
# hold, so the JVM's direct attempt reaches nothing and nothing is sent.
JVM_WIDER = (
    "not always direct: https://169.254.65536/ (a three-part form whose last part overflows (a name))",
)


def _want(case) -> str:
    return case.get("expect_by_runtime", {}).get(RUNTIME, case["expect"])


def _b64(text: str) -> str:
    return base64.b64encode(text.encode("utf-8")).decode("ascii")


def _load_spark_runner():
    spec = importlib.util.spec_from_file_location(
        "artio_spark_runner_conformance", REPOSITORY_ROOT / "runtime_images/spark_runner/runner.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


SPARK = _load_spark_runner()


def _spark(case):
    """The Spark runner's decision, record and driver JVM options, or the
    refusal message."""
    environment = dict(case["env"])
    try:
        proxy = SPARK.EgressProxy.from_environment(environment)
    except SPARK.ConfigurationError as error:
        return "refused " + str(error), None, "", []
    if proxy is None:
        return "direct", None, "", []
    chosen = proxy.proxy_for(case["url"])
    decision = "direct" if chosen is None else "proxy " + SPARK.egressproxy.canonical(chosen)
    warnings = []
    configuration = SPARK.proxy_configuration(proxy, environment, {}, "run-secret", warnings)
    return decision, proxy.redacted, configuration["spark.driver.extraJavaOptions"], warnings


def _check_refusal(case, message):
    want = _want(case)
    if case.get("must_not_contain"):
        assert case["must_not_contain"] not in message
    assert want.startswith("refused "), "refused ({}); want {}".format(message, want)
    assert want.split(" ", 1)[1] in message


def _noncanonical_ipv6(url: str) -> bool:
    host = urlsplit(url).netloc.rpartition("@")[2]
    if not host.startswith("["):
        return False
    text = host[1:host.index("]")].split("%", 1)[0].lower()
    try:
        return ipaddress.IPv6Address(text).compressed != text
    except ValueError:
        return False


def _inexpressible_address(url: str) -> bool:
    """An address http.nonProxyHosts cannot name: an IPv4 address in one of
    inet_aton's other forms (2852039166, 0xa9fea9fe, 169.16689662; the
    pattern matches host text only, and has no "digits only"), or one inside
    the NAT64 prefix in a form the runners' patterns do not list."""
    host = urlsplit(url).netloc.rpartition("@")[2]
    if host.startswith("["):
        try:
            return ipaddress.IPv6Address(host[1:host.index("]")]) in ipaddress.ip_network("64:ff9b::/96")
        except ValueError:
            return False
    host = host.rsplit(":", 1)[0] if host.count(":") == 1 else host
    host = host.rstrip(".").lower()
    egress = SPARK.egressproxy
    return egress._ip(host) is None and egress._inet_aton(host) is not None


def _check_jdk(case, jdk_decision, unmapped, narrowed):
    """The JDK's decision for a runner's options: the case's, or proxied
    where the case is direct for a reason the JVM cannot express."""
    want = _want(case)
    if jdk_decision == want:
        return
    if case["name"] in JVM_WIDER and jdk_decision == "direct":
        return
    assert want == "direct" and jdk_decision.startswith("proxy "), (
        "the JVM would decide {} where the rule decides {}".format(jdk_decision, want))
    # Narrower, never wider: an entry left out and named, or an IPv6 address
    # written other than as the JVM's text pattern names it.
    assert unmapped or _noncanonical_ipv6(case["url"]) or _inexpressible_address(case["url"]), (
        "the JVM proxies a destination the rule sends direct")
    narrowed.append(case["name"])


def test_the_jvm_reaches_proxies_over_the_schemes_the_spec_names() -> None:
    source = (REPOSITORY_ROOT / "runtime_images/java_runner/JavaRunner.java").read_text(encoding="utf-8")
    assert 'PROXY_SCHEMES = List.of("http")' in source
    assert SPEC["runtimes"][RUNTIME]["proxy_schemes"] == ["http"]
    assert list(SPARK.egressproxy.PROXY_SCHEMES) == SPEC["runtimes"][RUNTIME]["proxy_schemes"]


@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_spark_runner_conformance(case) -> None:
    decision, record, _, _ = _spark(case)
    if decision.startswith("refused "):
        _check_refusal(case, decision[len("refused "):])
        return
    assert decision == _want(case)
    if "record" in case:
        assert record == case["record"]


@pytest.fixture(scope="module")
def jvm_results(tmp_path_factory):
    build = tmp_path_factory.mktemp("proxy-conformance")
    (build / "ProxyConformanceDriver.java").write_text(DRIVER, encoding="utf-8")
    subprocess.run(
        ["javac", "--release", "17", "-d", str(build),
         str(REPOSITORY_ROOT / "runtime_images/java_runner/JavaRunner.java"),
         str(build / "ProxyConformanceDriver.java")],
        check=True,
    )
    lines = []
    for case in CASES:
        environment = "\n".join("{}={}".format(k, v) for k, v in case["env"].items())
        lines.append("\t".join((_b64(environment), _b64(case["url"]), _b64(_spark(case)[2]))))
    (build / "cases.tsv").write_text("\n".join(lines) + "\n", encoding="utf-8")
    completed = subprocess.run(
        ["java", "-cp", str(build), "ProxyConformanceDriver", str(build / "cases.tsv")],
        check=True, capture_output=True, text=True,
    )
    rows = [[base64.b64decode(f).decode("utf-8") for f in line.split("\t")]
            for line in completed.stdout.splitlines()]
    assert len(rows) == len(CASES)
    return {case["name"]: row for case, row in zip(CASES, rows, strict=True)}


@requires_jdk
@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_java_runner_conformance(case, jvm_results) -> None:
    decision, record, _, _, _, _ = jvm_results[case["name"]]
    if decision.startswith("refused "):
        _check_refusal(case, decision[len("refused "):])
        return
    assert decision == _want(case)
    if "record" in case:
        assert (None if record == "null" else record) == case["record"]


@requires_jdk
def test_the_jobs_jvm_decides_as_the_rule_does_or_narrower(jvm_results) -> None:
    narrowed_java, narrowed_spark = [], []
    for case in CASES:
        decision, _, options, unmapped, java_jdk, spark_jdk = jvm_results[case["name"]]
        if decision.startswith("refused "):
            continue
        spark_decision, _, spark_options, warnings = _spark(case)
        # The two runners hand the JVM the same options.
        assert spark_options == options, case["name"]
        spark_unmapped = [w for w in warnings if "NO_PROXY entries the JVM cannot express" in w]
        assert bool(spark_unmapped) == bool(unmapped), case["name"]
        _check_jdk(case, java_jdk, unmapped, narrowed_java)
        if spark_options:
            _check_jdk(case, spark_jdk, unmapped, narrowed_spark)
    # Only what http.nonProxyHosts cannot express: an entry with a port, an
    # IPv6 network, an IPv6 address written differently from the pattern.
    assert narrowed_java == narrowed_spark
    assert sorted(narrowed_java) == sorted(JVM_NARROWER), "\n".join(sorted(narrowed_java))
