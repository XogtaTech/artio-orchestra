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
      curl --fail --location --silent --show-error --output "$artifact_path" "$artifact_ref"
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