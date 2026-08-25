#!/bin/sh
set -eu

artifact_ref=${RAAGA_ARTIFACT_REF:-}
artifact_path=${RAAGA_ARTIFACT_PATH:-/work/app.jar}

if [ -z "$artifact_ref" ]; then
  echo "RAAGA_ARTIFACT_REF is required" >&2
  exit 64
fi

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
  *)
    echo "unsupported RAAGA_ARTIFACT_REF: $artifact_ref" >&2
    exit 64
    ;;
esac

if [ -n "${RAAGA_JAVA_MAIN_CLASS:-}" ]; then
  exec java -cp "${RAAGA_JAVA_CLASSPATH:-$artifact_path}" "$RAAGA_JAVA_MAIN_CLASS" "$@"
fi

exec java -jar "$artifact_path" "$@"