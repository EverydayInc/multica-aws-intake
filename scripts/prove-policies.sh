#!/usr/bin/env bash
# MATERIAL: ROPE. multica-aws-intake: prove the LIVE function roles are least privilege.
# Run after the stack is deployed. Read-only: IAM reads plus IAM Access Analyzer checks.
#
# For each function role: no attached managed policy; every inline policy passes
# validate-policy with no ERROR or SECURITY_WARNING finding; and check-access-not-granted
# returns PASS for the actions the bridge must never hold. Then policies/deployer.json
# is validated (validate-policy only: it grants deploy actions on purpose).
# The boundary multica-aws-intake-fn-boundary (bootstrap.yaml) gets the same two checks, and
# each role must carry it. Prints PROOF PASS per policy; exits 0 only if everything passes.
set -euo pipefail
REGION=${AWS_REGION:-us-east-1}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
ROLES=(multica-aws-intake-fn-consumer multica-aws-intake-fn-alarm)
NEVER='["sqs:SendMessage","sqs:PurgeQueue","sqs:SetQueueAttributes","sqs:DeleteQueue","secretsmanager:PutSecretValue","iam:PassRole","lambda:UpdateFunctionCode","sns:Publish","kms:Decrypt"]'
aws() { command aws --region "$REGION" --no-cli-pager "$@"; }

validate() { # label policy-json
  local out bad
  out=$(aws accessanalyzer validate-policy --policy-type IDENTITY_POLICY --policy-document "$2" --output json)
  jq -r --arg l "$1" '.findings[] | "  \($l): \(.findingType) \(.issueCode)"' <<<"$out"
  bad=$(jq '[.findings[] | select(.findingType == "ERROR" or .findingType == "SECURITY_WARNING")] | length' <<<"$out")
  [ "$bad" -eq 0 ]
}

not_granted() { # label policy-json
  local result
  result=$(aws accessanalyzer check-access-not-granted --policy-type IDENTITY_POLICY \
    --policy-document "$2" --access "$(jq -cn --argjson a "$NEVER" '[{actions: $a}]')" \
    --query result --output text)
  echo "  $1: check-access-not-granted $result"
  [ "$result" = "PASS" ]
}

status=0
account=$(aws sts get-caller-identity --query Account --output text)
BOUNDARY_ARN="arn:aws:iam::$account:policy/multica-aws-intake-fn-boundary"

# The ceiling first: even a role that grew an extra inline policy stays inside it.
version=$(aws iam get-policy --policy-arn "$BOUNDARY_ARN" --query Policy.DefaultVersionId --output text)
boundary=$(aws iam get-policy-version --policy-arn "$BOUNDARY_ARN" --version-id "$version" \
  --query PolicyVersion.Document --output json)
if validate multica-aws-intake-fn-boundary "$boundary" && not_granted multica-aws-intake-fn-boundary "$boundary"; then
  echo "PROOF PASS multica-aws-intake-fn-boundary"
else
  echo "PROOF FAIL multica-aws-intake-fn-boundary"; status=1
fi

for role in "${ROLES[@]}"; do
  ok=1
  attached=$(aws iam list-attached-role-policies --role-name "$role" --query 'length(AttachedPolicies)' --output text)
  [ "$attached" = "0" ] || { echo "  $role: $attached attached managed policies (expected 0)"; ok=0; }
  got=$(aws iam get-role --role-name "$role" --query 'Role.PermissionsBoundary.PermissionsBoundaryArn' --output text)
  [ "$got" = "$BOUNDARY_ARN" ] || { echo "  $role: permissions boundary is $got (expected $BOUNDARY_ARN)"; ok=0; }
  names=$(aws iam list-role-policies --role-name "$role" --query 'PolicyNames' --output text)
  [ -n "$names" ] || { echo "  $role: no inline policy"; ok=0; }
  for name in $names; do
    doc=$(aws iam get-role-policy --role-name "$role" --policy-name "$name" --query PolicyDocument --output json)
    validate "$role/$name" "$doc" || ok=0
    not_granted "$role/$name" "$doc" || ok=0
  done
  if [ "$ok" -eq 1 ]; then echo "PROOF PASS $role"; else echo "PROOF FAIL $role"; status=1; fi
done

if validate policies/deployer.json "$(cat "$ROOT/policies/deployer.json")"; then
  echo "PROOF PASS policies/deployer.json (validate-policy)"
else
  echo "PROOF FAIL policies/deployer.json (validate-policy)"; status=1
fi
exit "$status"
