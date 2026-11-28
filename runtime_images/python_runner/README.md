# runtime_images/python_runner

Python 3.12 slim image and entrypoint for local-pod Python jobs.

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
