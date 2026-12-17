# SKETCH (untested): AWS Health

AWS Health events reach EventBridge, not SNS. EventBridge is not an SNS subscriber protocol, but it can target SQS directly.

What has to change:
1. **Template:** replace `SourceSubscription` with an `AWS::Events::Rule` on the default bus, pattern `{"source": ["aws.health"]}`, with the intake queue as its target. Change the queue policy to allow `events.amazonaws.com` with `aws:SourceArn` = the rule ARN. `bootstrap.yaml` needs `events:PutRule`, `PutTargets`, `RemoveTargets`, `DeleteRule` and `DescribeRule` on that rule.
2. **An adapter in `src/bridge.py`:** the SQS body is the EventBridge event, not an SNS envelope. Validate `id` (UUID) as the idempotency source, `source == "aws.health"`, and `detail-type`. Use `detail.eventArn` only to *decide*, never to send.
3. **Event name** `intake-aws-health`, which keeps the no-dot rule. The event's own source `aws.health` is not usable as a filter name because the dot splits it.

Not done: no sample event captured, nothing deployed.
