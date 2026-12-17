# SKETCH (untested): AWS IP ranges

AWS publishes `ip-ranges.json` changes to `arn:aws:sns:us-east-1:806199016981:AmazonIpSpaceChanged`. The source is the AWS page [Subscribe to AWS IP address range notifications](https://docs.aws.amazon.com/vpc/latest/userguide/subscribe-notifications.html), read 2026-12-09.

What has to change:
1. **Parameters:** set `SourceTopicArn` to that topic and `EventName=intake-ip-ranges`. The `OfferCode` body filter doesn't apply, so the subscription filter has to change. AWS documents the message as `{"create-time": "yyyy-mm-ddThh:mm:ss+00:00", "synctoken": "0123456789", "md5": "...", "url": "..."}`, with no `offerCode`.
2. **An adapter in `src/bridge.py`:** validate `synctoken` (full-match digits) as `ref`, and validate `md5` (full-match 32 hex). Drop the price-list freshness check, or replace it with a GET of `ip-ranges.json` whose `syncToken` must be at least `ref`.
3. **Tests:** a fixture with the real envelope shape, the hostile-field cases, and the golden-bytes test. The body stays constant.

Not done: no message from this topic has been captured, so the shape above is the documented one, not an observed one.
