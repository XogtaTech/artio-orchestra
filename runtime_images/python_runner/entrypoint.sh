#!/bin/sh
set -eu

entrypoint=${ARTIO_ORCHESTRA_PYTHON_ENTRYPOINT:-}
artifact_ref=${ARTIO_ORCHESTRA_ARTIFACT_REF:-}
work_dir=${ARTIO_ORCHESTRA_WORK_DIR:-/work}

if [ -z "$entrypoint" ]; then
  echo "ARTIO_ORCHESTRA_PYTHON_ENTRYPOINT is required" >&2
  exit 64
fi

if [ -n "$artifact_ref" ]; then
  case "$entrypoint" in
    /*|../*|*/../*|*/..)
      echo "artifact-backed ARTIO_ORCHESTRA_PYTHON_ENTRYPOINT must remain under /work: $entrypoint" >&2
      exit 64
      ;;
  esac

  case "$artifact_ref" in
    https://*|http://*|file://*|/*|./*|../*) ;;
    *)
      echo "unsupported ARTIO_ORCHESTRA_ARTIFACT_REF: $artifact_ref" >&2
      exit 64
      ;;
  esac

  artifact_path="$work_dir/${entrypoint#./}"
  mkdir -p "$(dirname "$artifact_path")"
  case "$artifact_ref" in
    https://*|http://*)
      # The image's own Python fetches it (no curl in the image). -I keeps the
      # job's PYTHONPATH and working directory out of the download.
      python -I -c 'import shutil, sys, urllib.request
with urllib.request.urlopen(sys.argv[1]) as response, open(sys.argv[2], "wb") as output:
    shutil.copyfileobj(response, output)' "$artifact_ref" "$artifact_path"
      ;;
    file://*)
      cp "${artifact_ref#file://}" "$artifact_path"
      ;;
    /*|./*|../*)
      if [ "$artifact_ref" != "$artifact_path" ]; then
        cp "$artifact_ref" "$artifact_path"
      fi
      ;;
  esac
  entrypoint=$artifact_path
fi

exec python "$entrypoint" "$@"