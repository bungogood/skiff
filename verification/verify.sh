#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

export PATH="$PWD/verification/.lake/tools:$PATH"
: "${CHARON:=charon}"
: "${AENEAS:=aeneas}"

mkdir -p target
"$CHARON" cargo --preset=aeneas \
    --start-from 'crate::node::recovery::validate_recovered_entry,crate::node::recovery::validate_recovered_vote' \
    --dest-file "$PWD/target/generated.llbc" -- --locked -p skiff-core --lib
"$AENEAS" -backend lean -abort-on-error -no-progress-bar \
    -namespace Skiff -dest verification target/generated.llbc
cd verification
lake build Recovery
