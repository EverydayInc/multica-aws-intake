# Pointing the bridge at another source

Every example here is **SKETCH: untested**. Only the default (Bedrock price list, us-east-1) has run.

| Source | Change needed | File |
|---|---|---|
| Another AWS price-list offer | Parameters only | `price-list-other-offer.params.json` |
| AWS IP ranges (`AmazonIpSpaceChanged`) | An adapter in `src/bridge.py`: different envelope `Message`, no freshness URL | `ip-ranges.md` |
| AWS Health | An EventBridge rule → SQS in the template, plus an adapter | `aws-health.md` |

Rules that hold for any source:
- The POST body stays constant. The event decides *when* to post, never *what*.
- One stack per source. Each stack gets its own queue, trigger and secret.
- The event name follows the same rule: no dot, not a provider name.
- Each new field you read gets a full-match pattern, a `POISON{…}` reason and a test.

**Limit for any second stack:** resource names (`multica-aws-intake`, `-dlq`, `-consumer`, the secrets and alarms) are fixed in `template.src.yaml`. To run a second source in the same account and region, those names must be parameterised first. One stack per account and region is the rope's shape today.
