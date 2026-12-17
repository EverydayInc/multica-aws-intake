#!/usr/bin/env bash
# MATERIAL: ROPE. multica-aws-intake rope telemetry: who crossed, and what happened.
# Usage: scripts/telemetry.sh [days]   (default 30). Read-only.
#
# Env (for the Multica half; skipped if MULTICA_BIN is unset):
#   MULTICA_BIN    path to the multica CLI
#   MULTICA_FLAGS  e.g. "--profile everyday-prod --workspace-id <uuid>"
#   AUTOPILOT_ID   the Autopilot the intake trigger starts
set -euo pipefail
DAYS=${1:-30}
REGION=${AWS_REGION:-us-east-1}
aws() { command aws --region "$REGION" --no-cli-pager "$@"; }
start=$(( ($(date +%s) - DAYS * 86400) * 1000 ))

echo "== log codes, last $DAYS days"
for fn in consumer alarm; do
  echo "-- /aws/lambda/multica-aws-intake-$fn"
  aws logs filter-log-events --log-group-name "/aws/lambda/multica-aws-intake-$fn" \
      --start-time "$start" --query 'events[].message' --output json \
    | jq -r '.[] | fromjson? | .code // empty' | sort | uniq -c | sort -rn
done

echo "== queues (messages waiting)"
account=$(aws sts get-caller-identity --query Account --output text)
for q in multica-aws-intake multica-aws-intake-dlq; do
  n=$(aws sqs get-queue-attributes --queue-url "https://sqs.$REGION.amazonaws.com/$account/$q" \
      --attribute-names ApproximateNumberOfMessages --query 'Attributes.ApproximateNumberOfMessages' --output text)
  echo "$q $n"
done

if [ -n "${MULTICA_BIN:-}" ]; then
  echo "== Multica deliveries for $AUTOPILOT_ID (newest 50), by status"
  # shellcheck disable=SC2086
  "$MULTICA_BIN" $MULTICA_FLAGS autopilot deliveries "$AUTOPILOT_ID" --limit 50 --output json \
    | jq -r '.deliveries | group_by(.status) | map("\(length) \(.[0].status)") | .[]'
fi
