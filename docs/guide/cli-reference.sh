#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
bin=${1:-$here/../../target/debug}
help() { env -i "$bin/$1" "${@:2}" --help | sed 's/[[:space:]]*$//'; }
commands=$(help varve | awk '/^Commands:/{on=1; next} on && /^  [a-z]/{print $1} on && /^$/{exit}' | grep -vx help)
section() {
  echo
  echo "## \`$*\`"
  echo
  echo '```text'
  help "$@"
  echo '```'
}
{
  echo "# CLI reference"
  echo
  echo "Generated from \`varved --help\` and \`varve --help\` by"
  echo "\`docs/guide/cli-reference.sh\`; do not edit by hand."
  section varved
  section varve
  for c in $commands; do section varve "$c"; done
} > "$here/src/cli.md"
