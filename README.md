# multica-aws-intake

**MATERIAL: ROPE.** A temporary crossing, labelled as one. It was strung to find out whether AWS's own events can start Multica Autopilots safely. It is not a platform.
**REVIEW:** January 2027 Everyday ops meeting. At the review we renew it, promote it to wood, or roll it up.
**MUST NOT CARRY:** event content to an agent; more than one source topic, queue or webhook trigger per stack; high volume; incident response; more than one tenant; any secret other than one trigger token and HMAC per function. Details are under "Must not carry" below.

It takes one AWS SNS topic, filters it to one subject, and starts one Multica Autopilot through one signed webhook trigger. The default parameters are Everyday's deployment: a [Bedrock price-list publish](https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/price-notification.html) starts SW-001, the Bedrock Pricing Steward.

```
SNS price-list-api (AWS account 278350005181)
  | subscription: protocol sqs, body filter {"offerCode": [OfferCode]}
  v
SQS multica-aws-intake (SSE-SQS, 7 d) --10 receives--> multica-aws-intake-dlq (14 d)
  | event source mapping: batch 1, max concurrency 2
  v
Lambda multica-aws-intake-consumer
  validate -> freshness check -> POST {"event":"<EventName>","eventPayload":{}} (HMAC-signed)
  v
Multica webhook trigger (event_filters [{"event":"<EventName>"}]) -> Autopilot run

CloudWatch alarms -> SNS multica-aws-intake-alarms -> Lambda multica-aws-intake-alarm
                                                    -> Multica create_issue Autopilot (ticket)
                                                    -> email (fallback)
```

## In use at Everyday: the first week

These are measurements from Everyday's deployment, 2026-12-10 11:04 UTC to 2026-12-17 20:15 UTC (7 days 9 hours). They come from CloudWatch, the consumer's logs and the Autopilot's run list.

| Measure | Value |
|---|---|
| Bedrock price lists published by AWS | 5 |
| Delivered to Multica | 5, each starting one run, with no duplicates |
| Missed by the bridge and found by the daily backstop run | 0 |
| AWS publication time to Autopilot run start, median | 8 min 29 s |
| AWS publication time to Autopilot run start, fastest and slowest | 1 min 30 s and 16 min 37 s |
| How much earlier than the daily backstop run, median | 16 h 47 min |
| Messages held because the price file was stale | 2 of 5 (7 checks; released after 7 min and 15 min) |
| Sent to the dead-letter queue | 0 |
| Expired unread (7-day retention) | 0 |
| Lambda errors and throttles | 0 and 0 (12 invocations; slowest 6.5 s) |
| Alarms fired | 0 |

With 5 events, a p99 would mean nothing, so the table shows the slowest case instead. The time per event:

| AWS publication time (UTC) | Reached the bridge | Held for stale price file | Run started |
|---|---|---|---|
| 12-12 00:04:53 | +1:39 | none | +1:39 |
| 12-14 10:57:36 | +1:30 | none | +1:30 |
| 12-15 19:13:21 | +16:37 | none | +16:37 |
| 12-16 17:52:39 | +1:23 | 15:08 | +16:31 |
| 12-16 18:36:10 | +1:27 | 7:02 | +8:29 |

When the price file was already up to date, the bridge started the run less than a second after the message arrived. All of the delay came from AWS:
- once, the notice reached the bridge 16½ minutes after the publication time;
- twice, the notice arrived before the price file showed the new version, and the freshness hold waited for it.

Two price lists came 44 minutes apart, so "days apart" is not a safe assumption.

"Missed" is measured against the daily backstop run, and only covers days when that run read the price list. After the first real event there were 6 daily runs. On 3 days a separate SW-001 fault stopped the run before it read anything. The other 3 each found a version the bridge had already delivered.

## What it carries
- **One signal.** "A new version of this offer is published." The request body is a constant. No byte of the AWS event reaches the agent. The only variable value is the `Idempotency-Key` header, built from the validated SNS `MessageId` and the receive count.
- **Deliveries that survive outages.** SQS keeps each event for 7 days, so a Multica or Lambda outage doesn't lose it. A message that fails 10 receives moves to the DLQ and raises an alarm.
- **A freshness hold.** The event is only posted once `current/region_index.json` shows the new version, so the Autopilot never prices a stale copy from the CDN.

## Must not carry
- no event content to an agent (constant body);
- one source topic, one queue, one webhook trigger per stack;
- low volume (AWS price publishes, days apart);
- not for incident response or anything that must act within minutes;
- not multi-tenant;
- no secret other than one trigger token and HMAC per function.

## Way back
1. `aws cloudformation delete-stack --stack-name multica-aws-intake --role-arn <ExecRoleArn>`
2. Disable the Multica webhook trigger(s) on the Autopilot.
3. Nothing on the Multica host to remove: the bridge adds no host process, user, file or permission.

Disabling the Multica trigger is also the visible off switch. The consumer then logs `POST_REFUSED{ignored}`, keeps each message, and the DLQ alarm fires after about 20 minutes.

## Deploy

**Prerequisites:** AWS CLI v2, `jq`, Python 3.12+ (for tests and rendering), and the Multica CLI. The account is `ACCOUNT`, the region `us-east-1` (the price-list topic lives there).

0. **Operator rights.** Give the operator `policies/deployer.json`, for example as an IAM Identity Center permission-set inline policy. It uses AWS's documentation example account `111122223333` as a placeholder. Replace it with your account ID before you attach the policy. The tests use the same placeholder.
1. **Bootstrap, once, by someone who can create IAM roles and policies.** This creates:
   - the CloudFormation service role `multica-aws-intake-cfn-exec`, scoped to `multica-aws-intake*` names;
   - the permissions boundary `multica-aws-intake-fn-boundary`. The exec role can create function roles only with this boundary, and can't change the boundary itself.
   ```sh
   aws cloudformation deploy --stack-name multica-aws-intake-bootstrap \
     --template-file bootstrap.yaml --capabilities CAPABILITY_NAMED_IAM
   aws cloudformation describe-stacks --stack-name multica-aws-intake-bootstrap \
     --query 'Stacks[0].Outputs[?OutputKey==`ExecRoleArn`].OutputValue' --output text
   ```
2. **Stack, safe mode first** (mapping disabled, dry run):
   ```sh
   python3 scripts/render.py --check
   aws cloudformation deploy --stack-name multica-aws-intake --template-file template.yaml \
     --role-arn "$EXEC_ROLE_ARN" --capabilities CAPABILITY_NAMED_IAM \
     --parameter-overrides $(jq -r 'to_entries|map("\(.key)=\(.value)")|join(" ")' params/bedrock-us-east-1.json) \
     ConsumerEnabled=false DryRun=true
   ```
   Then confirm the AWS email subscription link if `AlertEmail` is set, and run `scripts/prove-policies.sh`. It must print `PROOF PASS` for both function roles.
3. **Multica side.**
   - Add a webhook trigger to the target Autopilot with `--event-filters-file` holding `[{"event":"intake-price-list"}]`.
   - Set a signing secret of at least 16 characters with `PUT /api/autopilots/{id}/triggers/{triggerId}/signing-secret`.
   - Read the trigger back and fail closed: `enabled`, `event_filters` exactly as set, `has_signing_secret: true`.
   - For alarms, do the same on a `create_issue` Autopilot with `[{"event":"intake-alarm"}]`.
4. **Secrets.** Never put them in argv, a log or a commit; feed them from stdin:
   ```sh
   aws secretsmanager put-secret-value --secret-id multica-aws-intake/consumer-webhook \
     --secret-string file:///dev/stdin <<EOF
   {"token":"$TOKEN","hmac":"$HMAC"}
   EOF
   ```
5. **Synthetic run, then go live.**
   - Redeploy with `DryRun=false`. Keep `ConsumerEnabled=false`.
   - Invoke once with the fixture and a fresh `MessageId`, so the idempotency key is new:
     ```sh
     jq --arg id "$(uuidgen | tr A-Z a-z)" '.Records[0].body |= (fromjson | .MessageId = $id | tojson)' \
       tests/fixtures/sqs-event-valid.json > /tmp/event.json
     aws lambda invoke --function-name multica-aws-intake-consumer --payload fileb:///tmp/event.json /tmp/out.json
     ```
     Expect `{"batchItemFailures": []}` and `ACCEPTED` in the log.
   - Redeploy with `ConsumerEnabled=true`.

## Telemetry
`scripts/telemetry.sh [days]` (default 30) prints:
- counts of each log code from both functions;
- the messages waiting in both queues;
- the Multica webhook deliveries by status.

For the Multica half, set:

| Variable | Meaning |
|---|---|
| `MULTICA_BIN` | Path to the multica CLI |
| `MULTICA_FLAGS` | For example `--profile everyday-prod --workspace-id <uuid>` |
| `AUTOPILOT_ID` | The Autopilot the intake trigger starts |

**Log codes.** Every line is one JSON object with `code`, `sqs_message_id`, `sns_message_id`, `count` and `ref` (the alarm function logs `code` and `sns_message_id`). A value is written only after it passes its pattern; otherwise it reads `invalid`.

| Code | Meaning | Message |
|---|---|---|
| `ACCEPTED` | Run admitted | deleted |
| `IGNORED_OFFER` | Another offer, or not a `Publish` | deleted |
| `DRYRUN_WOULD_POST` | Dry run | deleted |
| `POISON{body,type,topic,message_id,timestamp,message,fields,version,receive_count}` | Failed validation | kept, then the DLQ |
| `HOLD_STALE_INDEX` | `current` doesn't show the version yet, or couldn't be read | kept, backoff 60 s to 900 s |
| `POST_REFUSED{skipped,ignored,duplicate,unknown,http_400,http_401,http_404,http_413,http_429,http_other,transport}` | Multica didn't admit it | kept |
| `CONFIG_FAULT{event_name,secret}` | Bad event name, or unset/malformed secret | kept |
| `CONSUMER_FAULT` | Unexpected error (no text logged) | kept |
| `ALARM_POSTED` / `ALARM_IGNORED` / `ALARM_POST_REFUSED{…}` / `ALARM_FAULT` | Alarm function; refusals raise so that Lambda retries | — |

## Verify (contributors and coding agents)
See `AGENTS.md`. In short:

```sh
python3 scripts/render.py --check
python3 -m unittest discover -s tests -v
```

## Point it at another source
See `examples/README.md`. Another price-list offer is a parameter change. Other sources need an adapter row in `src/bridge.py`. Those examples are marked SKETCH and are untested.

## Known limits
- **A token and HMAC holder can still put a payload into the prompt.** The server doesn't enforce the constant body (Multica's `eventPayload` is forwarded). The upstream proposal for signal-only triggers (`forward_payload: false`) would close it.
- **An agent in a run started by someone who can write the Autopilot** can read the trigger token, rotate it, and edit filters and the prompt through the API. This is a property of the platform.
- **The webhook route is public.** The URL token plus the HMAC are the credentials. The HMAC is static (the body is constant), so it is a second secret, not replay protection.
- **Never change `SecretString` in the template.** CloudFormation would overwrite the values set with `put-secret-value`.
- **Keep `FilterPolicyScope` set explicitly.** Removing it in a later update is reported to fail with `Invalid value [null]` (cloudformation-coverage-roadmap #1840).
- **The template must stay under 51,200 bytes**, the CloudFormation inline-template limit. `render.py` enforces it.
- **The exec role can still pass any existing `multica-aws-intake-fn-*` role to Lambda.** It can only create such roles with the boundary attached, so the gap is a role of that name that someone else created without the boundary. `prove-policies.sh` checks that both function roles carry the boundary.
- **SNS `MessageId` is assumed to be a lowercase UUID.** If a real one isn't, every message lands in the DLQ and the alarm fires. Relax the pattern to the observed format (keep it full-match), redeploy, and redrive.

## License
Apache-2.0. See `LICENSE`.
