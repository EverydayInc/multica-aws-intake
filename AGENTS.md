# AGENTS.md: how a coding agent verifies this repo

The repo is small on purpose (MATERIAL: ROPE). Keep it that way: no dependency outside the
Python standard library plus the Lambda runtime's boto3, no new AWS permission without a
matching line in `bootstrap.yaml` and a test or proof that needs it.

## Verify (all must pass, in this order)
```sh
python3 scripts/render.py --check          # template.yaml matches src/bridge.py + template.src.yaml
python3 -m unittest discover -s tests -v   # stdlib only; local sockets on 127.0.0.1
bash -n scripts/*.sh
jq empty policies/deployer.json params/*.json examples/*.json
python3 -c "import ast; ast.parse(open('src/bridge.py').read())"
```
After changing `src/bridge.py` or `template.src.yaml`, run `python3 scripts/render.py` and
commit `template.yaml` with it.

## Invariants (tests pin each)
1. **Constant body.** Every request is `{"event":"<EVENT_NAME>","eventPayload":{}}`. The
   only variable bytes are the `Idempotency-Key` value (`<SNS MessageId>:<count>` or
   `alarm:<SNS MessageId>`), both full-match validated. Headers and their order are fixed;
   the golden-bytes test compares the raw request.
2. **Closed log vocabulary.** One JSON line per event; keys `code`, `sqs_message_id`,
   `sns_message_id`, `count`, `ref`; values only after they pass their pattern, else
   `invalid`. Never a token, HMAC, message body, exception text or response byte.
3. **Delete only on `accepted`** (and on `IGNORED_OFFER` / `DRYRUN_WOULD_POST`). Everything
   else keeps the message; poison reaches the DLQ after 10 receives.
4. **The consumer never raises.** It returns `{"batchItemFailures": [...]}`. The alarm
   handler raises only the fixed `RuntimeError("ALARM_POST_REFUSED")` so Lambda retries.
5. **Event names** match `^[a-z0-9][a-z0-9_-]{0,62}$` (no dot) and are not `github`,
   `gitlab`, `bitbucket` or `gitea`.
6. **template.yaml stays under 51,200 bytes** (CloudFormation's inline limit). No YAML
   anchors (CloudFormation rejects aliases), hence one `__BRIDGE_PY__` line per function.

## Do not
- Add any field of the AWS event to the POST body, a header, or a log line.
- Follow redirects, add retries inside the function, or log a response.
- Widen a role policy; `scripts/prove-policies.sh` must still print `PROOF PASS` twice.
