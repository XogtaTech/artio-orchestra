# The Spark runner validates a job's settings and builds its spark-submit
# command. spark-submit itself runs in a pod of the job's own Spark image
# (ARTIO_ORCHESTRA_SPARK_IMAGE, the image the driver and executors run), so
# the Spark that submits a job is the Spark that runs it, and this image
# carries no JVM, no Spark and none of their bundled libraries.
#
# The runtime is distroless Python 3.13 on Debian 13, the base of the Master,
# Agent and SQL runner images: no shell, no package manager and no pip. Every
# base is pinned by digest. The runner is a standard-library Python program
# (with the proxy rule's module beside it): the entrypoint is the interpreter
# and the runner, as argv.

FROM gcr.io/distroless/python3-debian13:nonroot@sha256:ea9e345788506e3b546f48ac256f461ab4c98bd08360878ae27fb1ec500304f0 AS runtime-base

FROM debian:13-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979 AS build

# The runtime has no useradd: its account files are the base's plus ours.
COPY --from=runtime-base /etc/passwd /etc/group /rootfs/etc/
RUN echo 'artio-orchestra:x:10001:10001:artio-orchestra:/home/artio-orchestra:/sbin/nologin' >> /rootfs/etc/passwd \
    && echo 'artio-orchestra:x:10001:' >> /rootfs/etc/group \
    && install -d -o 10001 -g 10001 /rootfs/home/artio-orchestra /rootfs/work

FROM runtime-base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HOME=/home/artio-orchestra

COPY --from=build /rootfs/ /
COPY runtime_images/spark_runner/runner.py /opt/artio-orchestra/spark_runner.py
# The estate's proxy rule, beside the runner, which imports it.
COPY libs/artio_orchestra_identity/src/artio_orchestra_identity/egressproxy.py /opt/artio-orchestra/egressproxy.py

# A run-to-completion job image, not a service: the job's exit status is its
# health, so there is nothing for a periodic check to probe.
HEALTHCHECK NONE

USER 10001:10001
WORKDIR /work
ENTRYPOINT ["/usr/bin/python3", "/opt/artio-orchestra/spark_runner.py"]
