#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

export PATH="$PWD/verification/.lake/tools:$PATH"
: "${CHARON:=charon}"
: "${AENEAS:=aeneas}"

mkdir -p target
roots='crate::node::recovery::validate_recovered_entry,crate::node::recovery::validate_recovered_vote'
roots+=',crate::node::recovery::advance_recovered_prefix'
roots+=',crate::node::commit::follower_commit_index'
roots+=',crate::node::commit::leader_commit_candidate,crate::node::commit::leader_commit_index'
roots+=',crate::node::log::can_replace_suffix'
roots+=',crate::node::election::candidate_log_is_up_to_date'
roots+=',crate::node::append_ack::append_ack'
roots+=',crate::node::receipt::advance_received,crate::node::receipt::retry_after'
"$CHARON" cargo --preset=aeneas \
    --start-from "$roots" \
    --dest-file "$PWD/target/generated.llbc" -- --locked -p skiff-core --lib
"$AENEAS" -backend lean -abort-on-error -no-progress-bar \
    -namespace Skiff -dest verification target/generated.llbc
(cd verification && lake build)
cargo test --locked --workspace
