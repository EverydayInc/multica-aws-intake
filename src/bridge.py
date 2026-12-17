# MATERIAL: ROPE. multica-aws-intake 0.1.0, a temporary crossing, not a road.
# MUST NOT CARRY: event content to an agent (the body is constant); more than one
#   source topic, queue and webhook trigger per stack; high volume; incident response
#   or anything that must act within minutes; more than one tenant; any secret other
#   than one trigger token and HMAC per function.
# REVIEW: January 2027 Everyday ops meeting: renew, promote to wood, or roll up.
"""AWS price-list events to a Multica webhook. Stdlib plus the runtime's boto3.

intake_handler: SQS (SNS envelope) -> validate -> freshness -> constant signed POST.
alarm_handler:  CloudWatch alarm via SNS -> constant signed POST to an alarm trigger.
Logs are one JSON line each, closed vocabulary, validated values only.
"""
import hashlib
import hmac
import http.client
import json
import os
import re
import urllib.parse

UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
VERSION = re.compile(r"[0-9]{14}")
STAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?Z")
COUNT = re.compile(r"[1-9][0-9]{0,4}")
TOKEN = re.compile(r"awt_[A-Za-z0-9_-]{43}")
EVENT = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}")
QUEUE_ARN = re.compile(r"arn:aws:sqs:([a-z0-9-]+):([0-9]{12}):([A-Za-z0-9_-]{1,80})")
RETRY_AFTER = re.compile(r"[0-9]{1,6}")
PROVIDERS = frozenset({"github", "gitlab", "bitbucket", "gitea"})
HOLD = (60, 120, 240, 480, 900, 900, 900, 900, 900, 900)
ALARMS = frozenset({
    "multica-aws-intake-dlq-not-empty",
    "multica-aws-intake-backlog-age",
    "multica-aws-intake-consumer-errors",
    "multica-aws-intake-alarm-errors",
})
USER_AGENT = "multica-aws-intake/1"
MAX_INDEX = 1 << 20
MAX_REPLY = 1 << 16

_sqs = None
_secrets = None
_creds = {}
_https = http.client.HTTPSConnection


def _clients():
    global _sqs, _secrets
    if _sqs is None or _secrets is None:
        import boto3
        _sqs = _sqs or boto3.client("sqs")
        _secrets = _secrets or boto3.client("secretsmanager")
    return _sqs, _secrets


def _env(name):
    return os.environ.get(name, "")


def _ok(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _log(code, **fields):
    print(json.dumps({"code": code, **fields}, sort_keys=True), flush=True)


def _event_name(var):
    name = _env(var)
    return name if _ok(EVENT, name) and name not in PROVIDERS else None


def _cred(secret_id):
    """(token, hmac) from Secrets Manager, cached only when well formed."""
    if secret_id in _creds:
        return _creds[secret_id]
    _, secrets = _clients()
    try:
        value = json.loads(secrets.get_secret_value(SecretId=secret_id)["SecretString"])
        token, key = value["token"], value["hmac"]
    except Exception:
        return None
    if not (_ok(TOKEN, token) and isinstance(key, str) and len(key) >= 16):
        return None
    _creds[secret_id] = (token, key)
    return _creds[secret_id]


def render_request(token, key, idem, event):
    """The only request this code sends: constant body, one variable header value."""
    body = b'{"event":"' + event.encode() + b'","eventPayload":{}}'
    sig = hmac.new(key.encode(), body, hashlib.sha256).hexdigest()
    headers = [
        ("User-Agent", USER_AGENT),
        ("Accept-Encoding", "identity"),
        ("Content-Type", "application/json"),
        ("Content-Length", str(len(body))),
        ("Idempotency-Key", idem),
        ("X-Hub-Signature-256", "sha256=" + sig),
        ("Connection", "close"),
    ]
    return "/api/webhooks/autopilots/" + token, headers, body


def send(host, path, headers, body):
    """POST once; no redirects. Returns (http status, reply status or None, Retry-After)."""
    conn = _https(host, timeout=15)
    try:
        conn.putrequest("POST", path, skip_accept_encoding=True)
        for name, value in headers:
            conn.putheader(name, value)
        conn.endheaders(body)
        reply = conn.getresponse()
        data = reply.read(MAX_REPLY + 1)
        status = None
        if reply.status == 200 and len(data) <= MAX_REPLY:
            try:
                parsed = json.loads(data)
                status = parsed.get("status") if isinstance(parsed, dict) else None
            except ValueError:
                pass
        return reply.status, status if isinstance(status, str) else None, reply.getheader("Retry-After")
    finally:
        conn.close()


def _reply_class(status, reply):
    if status == 200:
        return reply if reply in ("accepted", "skipped", "ignored", "duplicate") else "unknown"
    if status in (400, 401, 404, 413, 429):
        return "http_%d" % status
    return "transport" if status >= 500 else "http_other"


def _index_version():
    """14-digit version in FRESHNESS_URL's currentVersionUrl, or None on any doubt."""
    url = urllib.parse.urlsplit(_env("FRESHNESS_URL"))
    conn = None
    try:
        conn = _https(url.netloc, timeout=10)
        conn.request("GET", url.path, headers={"User-Agent": USER_AGENT, "Accept-Encoding": "identity"})
        reply = conn.getresponse()
        if reply.status != 200:
            return None
        data = reply.read(MAX_INDEX + 1)
        if len(data) > MAX_INDEX:
            return None
        current = json.loads(data)["regions"][_env("FRESHNESS_REGION")]["currentVersionUrl"]
        found = [part for part in current.split("/") if VERSION.fullmatch(part)]
        return found[0] if len(found) == 1 else None
    except Exception:
        return None
    finally:
        if conn is not None:
            conn.close()


def _queue_url(arn):
    m = QUEUE_ARN.fullmatch(arn) if isinstance(arn, str) else None
    if m is None:
        raise ValueError("queue arn")
    return "https://sqs.%s.amazonaws.com/%s/%s" % m.groups()


def _hold(record, seconds):
    sqs, _ = _clients()
    sqs.change_message_visibility(
        QueueUrl=_queue_url(record.get("eventSourceARN")),
        ReceiptHandle=record["receiptHandle"],
        VisibilityTimeout=seconds,
    )


def _intake(record, f):
    """Process one SQS record. True deletes it; False leaves it on the queue."""
    f["sqs_message_id"] = record.get("messageId") if _ok(UUID, record.get("messageId")) else "invalid"
    event = _event_name("EVENT_NAME")
    if event is None:
        _log("CONFIG_FAULT{event_name}", **f)
        return False
    raw = (record.get("attributes") or {}).get("ApproximateReceiveCount")
    if not _ok(COUNT, raw):
        f["count"] = "invalid"
        _log("POISON{receive_count}", **f)
        return False
    f["count"] = raw
    count = int(raw)

    def poison(reason):
        _log("POISON{%s}" % reason, **f)
        return False

    try:
        envelope = json.loads(record.get("body"))
    except (TypeError, ValueError):
        return poison("body")
    if not isinstance(envelope, dict):
        return poison("body")
    if envelope.get("Type") != "Notification":
        return poison("type")
    if envelope.get("TopicArn") != _env("SOURCE_TOPIC_ARN"):
        return poison("topic")
    sns_id = envelope.get("MessageId")
    if not _ok(UUID, sns_id):
        f["sns_message_id"] = "invalid"
        return poison("message_id")
    f["sns_message_id"] = sns_id
    if not _ok(STAMP, envelope.get("Timestamp")):
        return poison("timestamp")
    try:
        message = json.loads(envelope.get("Message"))
    except (TypeError, ValueError):
        return poison("message")
    if not isinstance(message, dict):
        return poison("message")
    offer, version, operation = (message.get(k) for k in ("offerCode", "version", "operation"))
    if not all(isinstance(v, str) for v in (offer, version, operation)):
        return poison("fields")
    if not _ok(VERSION, version):
        f["ref"] = "invalid"
        return poison("version")
    f["ref"] = version
    if operation != "Publish" or offer != _env("OFFER_CODE"):
        _log("IGNORED_OFFER", **f)
        return True

    current = _index_version()
    if current is None or current < version:
        _hold(record, HOLD[min(count, 10) - 1])
        _log("HOLD_STALE_INDEX", **f)
        return False
    if _env("DRY_RUN") == "true":
        _log("DRYRUN_WOULD_POST", **f)
        return True

    secret_id = _env("CONSUMER_SECRET_ID")
    cred = _cred(secret_id)
    if cred is None:
        _log("CONFIG_FAULT{secret}", **f)
        return False
    path, headers, body = render_request(cred[0], cred[1], "%s:%d" % (sns_id, count), event)
    try:
        status, reply, retry_after = send(_env("WEBHOOK_HOST"), path, headers, body)
    except (OSError, http.client.HTTPException):
        _log("POST_REFUSED{transport}", **f)
        return False
    cls = _reply_class(status, reply)
    if cls == "accepted":
        _log("ACCEPTED", **f)
        return True
    if status in (401, 404):
        _creds.pop(secret_id, None)
    if status in (400, 401, 404, 413):
        _hold(record, 300)
    elif status == 429:
        wait = int(retry_after) if _ok(RETRY_AFTER, retry_after) else 60
        _hold(record, min(max(wait, 1), 900))
    _log("POST_REFUSED{%s}" % cls, **f)
    return False


def intake_handler(event, context):
    failures = []
    records = event.get("Records") if isinstance(event, dict) else None
    for record in records if isinstance(records, list) else []:
        f = {"sqs_message_id": None, "sns_message_id": None, "count": None, "ref": None}
        try:
            delete = _intake(record, f)
        except Exception:
            _log("CONSUMER_FAULT", **f)
            delete = False
        if not delete:
            failures.append({"itemIdentifier": record.get("messageId") if isinstance(record, dict) else None})
    return {"batchItemFailures": failures}


def _alarm(event, f):
    """True when done (posted, or not ours); False when Lambda should retry."""
    records = event.get("Records") if isinstance(event, dict) else None
    if not (isinstance(records, list) and len(records) == 1 and isinstance(records[0], dict)):
        _log("ALARM_IGNORED", **f)
        return True
    sns = records[0].get("Sns") or {}
    try:
        alarm = json.loads(sns.get("Message"))
    except (TypeError, ValueError):
        alarm = None
    if not (
        sns.get("TopicArn") == _env("ALARM_TOPIC_ARN")
        and _ok(UUID, sns.get("MessageId"))
        and isinstance(alarm, dict)
        and alarm.get("AlarmName") in ALARMS
        and alarm.get("NewStateValue") == "ALARM"
    ):
        _log("ALARM_IGNORED", **f)
        return True
    f["sns_message_id"] = sns["MessageId"]
    event_name = _event_name("ALARM_EVENT_NAME")
    if event_name is None:
        _log("CONFIG_FAULT{event_name}", **f)
        return False
    secret_id = _env("ALARM_SECRET_ID")
    cred = _cred(secret_id)
    if cred is None:
        _log("CONFIG_FAULT{secret}", **f)
        return False
    path, headers, body = render_request(cred[0], cred[1], "alarm:" + sns["MessageId"], event_name)
    try:
        status, reply, _ = send(_env("WEBHOOK_HOST"), path, headers, body)
    except (OSError, http.client.HTTPException):
        status, reply = 0, None
    cls = _reply_class(status, reply) if status else "transport"
    if cls == "accepted":
        _log("ALARM_POSTED", **f)
        return True
    if status in (401, 404):
        _creds.pop(secret_id, None)
    _log("ALARM_POST_REFUSED{%s}" % cls, **f)
    return False


def alarm_handler(event, context):
    f = {"sns_message_id": None}
    try:
        done = _alarm(event, f)
    except Exception:
        _log("ALARM_FAULT", **f)
        done = False
    if not done:
        raise RuntimeError("ALARM_POST_REFUSED")
