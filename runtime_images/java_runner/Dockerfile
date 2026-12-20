# The runtime is distroless Java 21 on Debian 13: no shell, no package manager,
# no perl and no dpkg. Every base is pinned by digest. A JDK stage compiles
# the runner's entrypoint, JavaRunner, which takes the place of a shell
# script: it fetches the job's artifact and runs it in a child JVM.
#
# Built with this directory as the context:
#   docker build -t artio-orchestra-java-runner runtime_images/java_runner

FROM gcr.io/distroless/java21-debian13:nonroot@sha256:249e69f52732caa6fe4d316fbad209a624ca9652f9c3f61a0dfc91105bdee0e3 AS runtime-base

FROM eclipse-temurin:21-jdk-noble@sha256:a14f6874e06bff96fbb3eba067a30fdb3581cf6ec59e1666b0e32b8635242138 AS build

COPY JavaRunner.java /src/JavaRunner.java
RUN mkdir -p /classes /rootfs/opt/artio-orchestra \
    && javac --release 17 -d /classes /src/JavaRunner.java \
    && jar --create --file /rootfs/opt/artio-orchestra/java-runner.jar --main-class JavaRunner -C /classes .

# The runtime has no useradd: its account files are the base's plus ours.
COPY --from=runtime-base /etc/passwd /etc/group /rootfs/etc/
RUN echo 'artio-orchestra:x:10001:10001:artio-orchestra:/home/artio-orchestra:/sbin/nologin' >> /rootfs/etc/passwd \
    && echo 'artio-orchestra:x:10001:' >> /rootfs/etc/group \
    && install -d -o 10001 -g 10001 /rootfs/home/artio-orchestra /rootfs/work

FROM runtime-base

ENV HOME=/home/artio-orchestra

COPY --from=build /rootfs/ /

# A run-to-completion job image, not a service: the job's exit status is its
# health, so there is nothing for a periodic check to probe.
HEALTHCHECK NONE

USER 10001:10001
WORKDIR /work
# The runner's own JVM only fetches the artifact and waits for the job's JVM,
# so it gets a small heap; these flags take precedence over JAVA_TOOL_OPTIONS,
# which the job's JVM still receives unchanged.
ENTRYPOINT ["/usr/bin/java", "-XX:+UseSerialGC", "-Xmx64m", "-XX:TieredStopAtLevel=1", "-jar", "/opt/artio-orchestra/java-runner.jar"]
