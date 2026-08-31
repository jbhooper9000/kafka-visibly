#!/usr/bin/env bash
# Creates the two contract topics (BLUEPRINT §3.1). Idempotent.
set -euo pipefail

rpk() { docker exec redpanda rpk "$@"; }

rpk topic create cells --partitions 8 --replicas 1 \
  --topic-config cleanup.policy=delete \
  --topic-config retention.ms=-1 \
  || echo "cells already exists"

rpk topic create control --partitions 1 --replicas 1 \
  --topic-config cleanup.policy=compact \
  || echo "control already exists"

rpk topic list
