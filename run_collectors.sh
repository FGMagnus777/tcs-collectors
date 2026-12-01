#!/usr/bin/env bash
# Muse collectors wrapper.
# Egress on this VM REQUIRES the proxy env vars (direct connects fail — see probe log);
# only the bracketed-IPv6 tokens in no_proxy are stripped, since those crash strict
# parsers (httpx). Logs land under ~/workspace/collectors/logs/, never /tmp.
set -u
cd "$(dirname "$0")"
clean_no_proxy=$(printf '%s' "${no_proxy:-}" | tr ',' '\n' | grep -v '\[' | paste -sd, -)
export no_proxy="$clean_no_proxy" NO_PROXY="$clean_no_proxy"
mkdir -p logs
ts=$(date +%Y%m%d-%H%M%S)
python3 run_collectors.py "$@" 2>&1 | tee "logs/run-$ts.log"
