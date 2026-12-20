# runtime_images/python_runner

Python 3.13 image and entrypoint for local-pod Python jobs, and the image
for `SHELL` jobs (it keeps `/bin/sh`).

The base is `debian:13-slim`, pinned by digest, with Debian's own `python3`
(the interpreter the distroless Orchestra images ship) and `python` on PATH.
The image has no pip, setuptools, wheel or ensurepip, and no curl: the
runner fetches HTTP(S) artifacts with Python's `urllib`, verifying TLS against
the image's CA certificates. Jobs use the standard library; a job that needs
third-party packages brings its own image (`runtime_type: container`).

Set `ARTIO_ORCHESTRA_PYTHON_ENTRYPOINT` to the script path. With no artifact reference, the
path addresses code baked into the image. When `ARTIO_ORCHESTRA_ARTIFACT_REF` is present,
the runner downloads HTTP(S) references or copies mounted absolute, relative,
and `file://` paths to that relative location under `/work`. Cloud object
references must be mounted by the workload or exposed as short-lived HTTPS
URLs; the runner does not accept or resolve credentials.

The runner executes `python <entrypoint> <args>`. Standard Python environment
variables such as `PYTHONPATH` and `PYTHONUNBUFFERED` remain available. The
injected `ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF` and opaque
`ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64` variables are inherited unchanged by the job.

The image runs as UID/GID 10001 with a writable `/work` directory. Build with:

```bash
docker build -t artio-orchestra-python-runner runtime_images/python_runner
```
