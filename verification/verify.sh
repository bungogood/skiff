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
roots+=',crate::node::progress::accept_durable'
roots+=',crate::node::receipt::advance_received,crate::node::receipt::retry_after'
"$CHARON" cargo --preset=aeneas \
    --start-from "$roots" \
    --dest-file "$PWD/target/generated.llbc" -- --locked -p skiff-core --lib
"$AENEAS" -backend lean -abort-on-error -no-progress-bar \
    -namespace Skiff -dest verification target/generated.llbc

dtls_roots='crate::udp::dtls::admit_pairwise,crate::udp::dtls::install_group_key'
dtls_roots+=',crate::protocol::multicast_data_kind'
"$CHARON" cargo --preset=aeneas \
    --start-from "$dtls_roots" \
    --dest-file "$PWD/target/GeneratedDtls.llbc" -- --locked -p skiff-transport --lib
"$AENEAS" -backend lean -abort-on-error -no-progress-bar \
    -namespace SkiffDtls -dest verification target/GeneratedDtls.llbc

(cd verification && lake build)
cargo test --locked --workspace
