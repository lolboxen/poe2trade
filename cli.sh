#!/usr/bin/env bash
set -eu

case "${1:-}" in
  [Rr][Uu][Nn]) shift ;;
  *)
    echo "Usage: ${0##*/} run" >&2
    exit 2
    ;;
esac

project_dir=$(dirname "$0")
scala_version=$(awk -F '"' '
  $1 ~ /^[[:space:]]*ThisBuild[[:space:]]*\/[[:space:]]*scalaVersion[[:space:]]*:=/ {
    print $2
    exit
  }
' "$project_dir/build.sbt")
if [[ -z "$scala_version" ]]; then
  echo "Could not read scalaVersion from build.sbt." >&2
  exit 1
fi

launcher="$project_dir/target/out/jvm/scala-$scala_version/poe2trade/universal/stage/bin/poe2trade"
if [[ ! -x "$launcher" ]]; then
  echo "Staged launcher missing or not executable. Run sbt stage first." >&2
  exit 1
fi

exec "$launcher" "$@"
