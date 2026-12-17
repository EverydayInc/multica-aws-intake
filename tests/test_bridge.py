"""multica-aws-intake tests. Stdlib unittest only: python3 -m unittest discover -s tests -v"""
import contextlib
import copy
import hashlib
import hmac
import http.client
import importlib.util
import io
import json
import os
import pathlib
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent
FIXTURE = ROOT / "tests" / "fixtures" / "sqs-event-valid.json"
TOKEN = "awt_" + "Ab3_-" * 8 + "xyz"
KEY = "k" * 32
ALARM_TOKEN = "awt_" + "Z9" * 21 + "q"
ALARM_KEY = "a" * 24
TOPIC = "arn:aws:sns:us-east-1:278350005181:price-list-api"
ALARM_TOPIC = "arn:aws:sns:us-east-1:111122223333:multica-aws-intake-alarms"
CANARY = "CANARY-7f3a"
INDEX_PATH = "/offers/v1.0/aws/AmazonBedrockFoundationModels/current/region_index.json"
LOG_KEYS = {"code", "sqs_message_id", "sns_message_id", "count", "ref"}
CODES = {
    "ACCEPTED", "IGNORED_OFFER", "HOLD_STALE_INDEX", "DRYRUN_WOULD_POST", "CONSUMER_FAULT",
    "CONFIG_FAULT{event_name}", "CONFIG_FAULT{secret}",
    "ALARM_POSTED", "ALARM_IGNORED", "ALARM_FAULT",
}
CODE_PREFIXES = ("POISON{", "POST_REFUSED{", "ALARM_POST_REFUSED{")


def load_bridge():
    spec = importlib.util.spec_from_file_location("bridge_under_test", ROOT / "src" / "bridge.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


bridge = load_bridge()


def index_body(version="20261208131252"):
    return json.dumps({"regions": {"us-east-1": {
        "regionCode": "us-east-1",
        "currentVersionUrl": "/offers/v1.0/aws/AmazonBedrockFoundationModels/%s/us-east-1/index.json" % version,
    }}}).encode()


class RawServer:
    """Records raw request bytes; answers POST with .reply and GET with .index."""

    def __init__(self):
        self.requests = []
        self.reply = (200, [], b'{"status":"accepted"}')
        self.index = (200, [], index_body())
        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(16)
        self.port = self.sock.getsockname()[1]
        self.host = "127.0.0.1:%d" % self.port
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self):
        while True:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            with conn:
                conn.settimeout(5)
                data = b""
                while b"\r\n\r\n" not in data:
                    chunk = conn.recv(65536)
                    if not chunk:
                        break
                    data += chunk
                head, _, body = data.partition(b"\r\n\r\n")
                length = 0
                for line in head.split(b"\r\n")[1:]:
                    name, _, value = line.partition(b":")
                    if name.strip().lower() == b"content-length":
                        length = int(value.strip())
                while len(body) < length:
                    body += conn.recv(65536)
                method = head.split(b" ", 1)[0]
                status, headers, payload = self.index if method == b"GET" else self.reply
                if method == b"POST":
                    self.requests.append(head + b"\r\n\r\n" + body)
                out = b"HTTP/1.1 %d X\r\n" % status
                for name, value in headers:
                    out += ("%s: %s\r\n" % (name, value)).encode()
                out += b"Content-Length: %d\r\nConnection: close\r\n\r\n" % len(payload) + payload
                conn.sendall(out)

    def close(self):
        self.sock.close()


class FakeSqs:
    def __init__(self, fail=False):
        self.calls = []
        self.fail = fail

    def change_message_visibility(self, **kw):
        if self.fail:
            raise RuntimeError("boom " + CANARY)
        self.calls.append(kw)


class FakeSecrets:
    def __init__(self, values):
        self.values = values
        self.reads = 0

    def get_secret_value(self, SecretId):
        self.reads += 1
        return {"SecretString": self.values[SecretId]}


def golden(host, token, key, idem, event="intake-price-list"):
    body = ('{"event":"%s","eventPayload":{}}' % event).encode()
    sig = hmac.new(key.encode(), body, hashlib.sha256).hexdigest()
    head = (
        "POST /api/webhooks/autopilots/%s HTTP/1.1\r\n"
        "Host: %s\r\n"
        "User-Agent: multica-aws-intake/1\r\n"
        "Accept-Encoding: identity\r\n"
        "Content-Type: application/json\r\n"
        "Content-Length: %d\r\n"
        "Idempotency-Key: %s\r\n"
        "X-Hub-Signature-256: sha256=%s\r\n"
        "Connection: close\r\n\r\n"
    ) % (token, host, len(body), idem, sig)
    return head.encode() + body


class Base(unittest.TestCase):
    def setUp(self):
        self.server = RawServer()
        self.addCleanup(self.server.close)
        self.env = {
            "SOURCE_TOPIC_ARN": TOPIC,
            "OFFER_CODE": "AmazonBedrockFoundationModels",
            "EVENT_NAME": "intake-price-list",
            "FRESHNESS_URL": "http://%s%s" % (self.server.host, INDEX_PATH),
            "FRESHNESS_REGION": "us-east-1",
            "WEBHOOK_HOST": self.server.host,
            "DRY_RUN": "false",
            "CONSUMER_SECRET_ID": "consumer",
            "ALARM_SECRET_ID": "alarm",
            "ALARM_TOPIC_ARN": ALARM_TOPIC,
            "ALARM_EVENT_NAME": "intake-alarm",
        }
        saved = {k: os.environ.get(k) for k in self.env}
        self.addCleanup(lambda: [os.environ.pop(k, None) if v is None else os.environ.__setitem__(k, v)
                                 for k, v in saved.items()])
        os.environ.update(self.env)
        self.sqs = FakeSqs()
        self.secrets = FakeSecrets({
            "consumer": json.dumps({"token": TOKEN, "hmac": KEY}),
            "alarm": json.dumps({"token": ALARM_TOKEN, "hmac": ALARM_KEY}),
        })
        bridge._sqs, bridge._secrets = self.sqs, self.secrets
        bridge._creds.clear()
        bridge._https = lambda host, timeout: http.client.HTTPConnection(host, timeout=timeout)
        self.base = json.loads(FIXTURE.read_text())["Records"][0]

    # --- builders -----------------------------------------------------------------
    def record(self, envelope=None, message=None, count="1", raw_body=None):
        rec = copy.deepcopy(self.base)
        env = json.loads(rec["body"])
        msg = json.loads(env["Message"])
        if message:
            msg.update(message)
        env["Message"] = json.dumps(msg)
        if envelope:
            env.update(envelope)
        rec["body"] = raw_body if raw_body is not None else json.dumps(env)
        rec["attributes"]["ApproximateReceiveCount"] = count
        return rec

    def run_intake(self, rec):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            result = bridge.intake_handler({"Records": [rec]}, None)
        lines = [json.loads(line) for line in out.getvalue().splitlines()]
        deleted = result == {"batchItemFailures": []}
        if not deleted:
            self.assertEqual(result, {"batchItemFailures": [{"itemIdentifier": rec.get("messageId")}]})
        return deleted, lines, out.getvalue()

    def golden_for(self, rec):
        env = json.loads(rec["body"])
        idem = "%s:%s" % (env["MessageId"], rec["attributes"]["ApproximateReceiveCount"])
        return golden(self.server.host, TOKEN, KEY, idem)


class TestHostileInputs(Base):
    """1. Each hostile field yields keep+POISON, delete+IGNORED_OFFER, or the golden request."""

    def test_hostile_fields(self):
        cases = [
            ({"envelope": {"Subject": CANARY + "\x1b[31m\n" + "S" * 10240}}, "golden"),
            ({"message": {"note": CANARY, "url": {"JSON": "javascript:" + CANARY}}}, "golden"),
            ({"message": {"version": "20261208131252\n"}}, "POISON{version}"),
            ({"message": {"version": "2026120813125"}}, "POISON{version}"),
            ({"message": {"version": 20261208131252}}, "POISON{fields}"),
            ({"message": {"offerCode": "AmazonEC2"}}, "IGNORED_OFFER"),
            ({"message": {"offerCode": CANARY + "\n"}}, "IGNORED_OFFER"),
            ({"message": {"operation": "Delete"}}, "IGNORED_OFFER"),
            ({"envelope": {"MessageId": "5D2C1F2E-8B7A-4C3D-9E1F-0A2B3C4D5E6F"}}, "POISON{message_id}"),
            ({"envelope": {"Timestamp": "2026-12-08 13:14:01Z"}}, "POISON{timestamp}"),
            ({"envelope": {"Timestamp": "2026-12-08T13:14:01.123Z\n"}}, "POISON{timestamp}"),
            ({"envelope": {"Message": "not json " + CANARY}}, "POISON{message}"),
            ({"envelope": {"Message": "[1,2]"}}, "POISON{message}"),
            ({"envelope": {"TopicArn": TOPIC + "-evil"}}, "POISON{topic}"),
            ({"envelope": {"Type": "SubscriptionConfirmation"}}, "POISON{type}"),
            ({"raw_body": "{" + CANARY}, "POISON{body}"),
            ({"raw_body": "[]"}, "POISON{body}"),
        ]
        for kwargs, expect in cases:
            with self.subTest(expect=expect, kwargs=repr(kwargs)[:80]):
                self.server.requests.clear()
                rec = self.record(**kwargs)
                deleted, lines, _ = self.run_intake(rec)
                if expect == "golden":
                    self.assertTrue(deleted)
                    self.assertEqual(lines[-1]["code"], "ACCEPTED")
                    self.assertEqual(self.server.requests, [self.golden_for(rec)])
                else:
                    self.assertEqual(lines[-1]["code"], expect)
                    self.assertEqual(self.server.requests, [])
                    self.assertEqual(deleted, expect == "IGNORED_OFFER")


class TestMalformedInvocations(Base):
    """A non-SQS invocation never raises out of the consumer."""

    def test_non_dict_event_and_record(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            for event in (None, [], "x", 7, {"Records": "x"}, {}):
                self.assertEqual(bridge.intake_handler(event, None), {"batchItemFailures": []})
            result = bridge.intake_handler({"Records": ["x", None]}, None)
        self.assertEqual(result, {"batchItemFailures": [{"itemIdentifier": None}, {"itemIdentifier": None}]})
        self.assertEqual([json.loads(line)["code"] for line in out.getvalue().splitlines()],
                         ["CONSUMER_FAULT", "CONSUMER_FAULT"])


class TestGoldenBytes(Base):
    """2. The whole request, headers included, equals the golden request."""

    def test_fixture_request_is_golden(self):
        deleted, lines, _ = self.run_intake(self.record())
        self.assertTrue(deleted)
        self.assertEqual(len(self.server.requests), 1)
        expected = golden(self.server.host, TOKEN, KEY, "5d2c1f2e-8b7a-4c3d-9e1f-0a2b3c4d5e6f:1")
        self.assertEqual(self.server.requests[0], expected)
        self.assertIn(b"\r\nHost: " + self.server.host.encode() + b"\r\n", self.server.requests[0])

    def test_only_idempotency_key_varies(self):
        for count in ("1", "7", "99999"):
            self.server.requests.clear()
            rec = self.record(count=count, envelope={"MessageId": "00000000-0000-4000-8000-00000000000%s" % count[-1]})
            self.run_intake(rec)
            self.assertEqual(self.server.requests, [self.golden_for(rec)])


class TestVectors(Base):
    """3. r3 §8.7 MessageId and receive-count vectors."""

    def test_message_id_vectors(self):
        good = "5d2c1f2e-8b7a-4c3d-9e1f-0a2b3c4d5e6f"
        bad = [
            good.upper(), good[:-1], good + "0", good + "\n", " " + good,
            good[:-1] + "\u0663", good[:8] + "\x00" + good[9:], good[:8] + ":" + good[9:],
            "", "zzzzzzzz-zzzz-zzzz-zzzz-zzzzzzzzzzzz",
        ]
        for value in bad:
            with self.subTest(value=repr(value)):
                deleted, lines, _ = self.run_intake(self.record(envelope={"MessageId": value}))
                self.assertFalse(deleted)
                self.assertEqual(lines[-1]["code"], "POISON{message_id}")
                self.assertEqual(lines[-1]["sns_message_id"], "invalid")
        self.server.requests.clear()
        deleted, lines, _ = self.run_intake(self.record(envelope={"MessageId": good}))
        self.assertTrue(deleted)

    def test_receive_count_vectors(self):
        for value in ("0", "-1", "01", "1e1", "100000", " 1", "1\n", "", "\u0661"):
            with self.subTest(value=repr(value)):
                deleted, lines, _ = self.run_intake(self.record(count=value))
                self.assertFalse(deleted)
                self.assertEqual(lines[-1]["code"], "POISON{receive_count}")
                self.assertEqual(lines[-1]["count"], "invalid")
        self.server.requests.clear()
        rec = self.record(count="99999")
        deleted, _, _ = self.run_intake(rec)
        self.assertTrue(deleted)
        self.assertEqual(self.server.requests, [self.golden_for(rec)])


class TestLogHygiene(Base):
    """4. No canary, escape, newline payload or 10 KiB string reaches stdout."""

    def test_hostile_bytes_never_logged(self):
        big = "B" * 10240
        hostile = CANARY + "\x1b[2J\r\n" + big
        records = [
            self.record(envelope={"Subject": hostile}),
            self.record(envelope={"MessageId": hostile}),
            self.record(envelope={"Timestamp": hostile}),
            self.record(envelope={"TopicArn": hostile}),
            self.record(envelope={"Message": hostile}),
            self.record(message={"version": hostile}),
            self.record(message={"offerCode": hostile}),
            self.record(count=hostile),
            self.record(raw_body=hostile),
        ]
        self.server.reply = (400, [("X-Echo", CANARY)], (CANARY + big).encode())
        self.sqs.fail = True
        captured = ""
        for rec in records:
            _, lines, text = self.run_intake(rec)
            captured += text
            for line in lines:
                self.assertLessEqual(set(line), LOG_KEYS)
                self.assertTrue(line["code"] in CODES or line["code"].startswith(CODE_PREFIXES), line["code"])
        for needle in (CANARY, "\x1b", "\\u001b", big[:64], "boom"):
            self.assertNotIn(needle, captured)
        self.assertEqual(len(captured.splitlines()), len(records))


class TestEventNameRule(Base):
    """5. Bad event names are a config fault: keep, no POST."""

    def test_bad_event_names(self):
        for name in ("aws.health", "github", "gitlab", "Intake", "", "a" * 64, "-x", "intake price"):
            with self.subTest(name=name):
                os.environ["EVENT_NAME"] = name
                deleted, lines, _ = self.run_intake(self.record())
                self.assertFalse(deleted)
                self.assertEqual(lines[-1]["code"], "CONFIG_FAULT{event_name}")
        self.assertEqual(self.server.requests, [])
        os.environ["EVENT_NAME"] = "a" * 63
        deleted, _, _ = self.run_intake(self.record())
        self.assertTrue(deleted)


class TestResponseTable(Base):
    """6. Each server answer maps to delete/keep and the right visibility."""

    def check(self, reply, code, deleted, visibility=None):
        self.server.reply = reply
        self.sqs.calls.clear()
        got, lines, _ = self.run_intake(self.record())
        self.assertEqual(got, deleted)
        self.assertEqual(lines[-1]["code"], code)
        self.assertEqual([c["VisibilityTimeout"] for c in self.sqs.calls], [] if visibility is None else [visibility])
        for call in self.sqs.calls:
            self.assertEqual(call["QueueUrl"], "https://sqs.us-east-1.amazonaws.com/111122223333/multica-aws-intake")
            self.assertEqual(call["ReceiptHandle"], "SYNTHETIC-RECEIPT-HANDLE")

    def test_table(self):
        self.check((200, [], b'{"status":"accepted","run_id":"x"}'), "ACCEPTED", True)
        for status in ("skipped", "ignored", "duplicate"):
            self.check((200, [], json.dumps({"status": status}).encode()), "POST_REFUSED{%s}" % status, False)
        self.check((200, [], b'{"status":"weird"}'), "POST_REFUSED{unknown}", False)
        self.check((200, [], b"not json"), "POST_REFUSED{unknown}", False)
        self.check((200, [], b'{"status":"accepted"}' + b" " * 70000), "POST_REFUSED{unknown}", False)
        for code in (400, 401, 404, 413):
            self.check((code, [], b"{}"), "POST_REFUSED{http_%d}" % code, False, 300)
        self.check((429, [("Retry-After", "5")], b""), "POST_REFUSED{http_429}", False, 5)
        self.check((429, [("Retry-After", "0")], b""), "POST_REFUSED{http_429}", False, 1)
        self.check((429, [("Retry-After", "5000")], b""), "POST_REFUSED{http_429}", False, 900)
        self.check((429, [("Retry-After", "Wed, 21 Oct 2026 07:28:00 GMT")], b""), "POST_REFUSED{http_429}", False, 60)
        self.check((429, [], b""), "POST_REFUSED{http_429}", False, 60)
        self.check((500, [], b""), "POST_REFUSED{transport}", False)
        self.check((503, [], b""), "POST_REFUSED{transport}", False)
        self.check((302, [("Location", "https://evil.example/")], b""), "POST_REFUSED{http_other}", False)
        self.assertEqual(len(self.server.requests), 19)

    def test_connection_refused_is_transport(self):
        dead = socket.socket()
        dead.bind(("127.0.0.1", 0))
        port = dead.getsockname()[1]
        dead.close()
        os.environ["WEBHOOK_HOST"] = "127.0.0.1:%d" % port
        deleted, lines, _ = self.run_intake(self.record())
        self.assertFalse(deleted)
        self.assertEqual(lines[-1]["code"], "POST_REFUSED{transport}")

    def test_rejected_credential_is_reread(self):
        self.server.reply = (404, [], b"")
        self.run_intake(self.record())
        self.server.reply = (200, [], b'{"status":"accepted"}')
        self.run_intake(self.record())
        self.assertEqual(self.secrets.reads, 2)

    def test_malformed_secret_is_config_fault(self):
        for value in ('{"token":"","hmac":""}', '{"token":"%s","hmac":"short"}' % TOKEN, "nope",
                      '{"token":"awt_bad","hmac":"%s"}' % KEY):
            with self.subTest(value=value):
                bridge._creds.clear()
                self.secrets.values["consumer"] = value
                deleted, lines, _ = self.run_intake(self.record())
                self.assertFalse(deleted)
                self.assertEqual(lines[-1]["code"], "CONFIG_FAULT{secret}")
        self.assertEqual(self.server.requests, [])

    def test_dry_run_posts_nothing_and_reads_no_secret(self):
        os.environ["DRY_RUN"] = "true"
        deleted, lines, _ = self.run_intake(self.record())
        self.assertTrue(deleted)
        self.assertEqual(lines[-1]["code"], "DRYRUN_WOULD_POST")
        self.assertEqual((self.server.requests, self.secrets.reads), ([], 0))

    def test_unexpected_fault_keeps_message_and_hides_text(self):
        self.server.reply = (400, [], b"")
        self.sqs.fail = True
        deleted, lines, text = self.run_intake(self.record())
        self.assertFalse(deleted)
        self.assertEqual(lines[-1]["code"], "CONSUMER_FAULT")
        self.assertNotIn(CANARY, text)


class TestFreshness(Base):
    """7. Stale or unreadable index holds on the backoff schedule; equal or newer posts."""

    def test_stale_index_holds(self):
        self.server.index = (200, [], index_body("20261203074512"))
        for count, expected in (("1", 60), ("2", 120), ("4", 480), ("10", 900), ("11", 900)):
            with self.subTest(count=count):
                self.sqs.calls.clear()
                deleted, lines, _ = self.run_intake(self.record(count=count))
                self.assertFalse(deleted)
                self.assertEqual(lines[-1]["code"], "HOLD_STALE_INDEX")
                self.assertEqual([c["VisibilityTimeout"] for c in self.sqs.calls], [expected])
        self.assertEqual(self.server.requests, [])

    def test_equal_or_newer_posts(self):
        for version in ("20261208131252", "20270101000000"):
            with self.subTest(version=version):
                self.server.index = (200, [], index_body(version))
                deleted, lines, _ = self.run_intake(self.record())
                self.assertTrue(deleted)
                self.assertEqual(lines[-1]["code"], "ACCEPTED")

    def test_unreadable_index_holds(self):
        bad = [
            (302, [("Location", "http://%s%s" % (self.server.host, INDEX_PATH))], b""),
            (404, [], b""),
            (200, [], b"{}"),
            (200, [], b"not json"),
            (200, [], b'{"regions":{"us-east-1":{"currentVersionUrl":"/no/version/here"}}}'),
            (200, [], index_body() + b" " * (1 << 20)),
        ]
        for reply in bad:
            with self.subTest(status=reply[0], size=len(reply[2])):
                self.server.index = reply
                self.sqs.calls.clear()
                deleted, lines, _ = self.run_intake(self.record())
                self.assertFalse(deleted)
                self.assertEqual(lines[-1]["code"], "HOLD_STALE_INDEX")
                self.assertEqual([c["VisibilityTimeout"] for c in self.sqs.calls], [60])
        self.assertEqual(self.server.requests, [])


class TestAlarmHandler(Base):
    """8. Only a valid ALARM for one of the four alarms posts, with a constant body."""

    def alarm_event(self, topic=ALARM_TOPIC, name="multica-aws-intake-dlq-not-empty", state="ALARM",
                    message_id="11111111-2222-4333-8444-555555555555"):
        message = {"AlarmName": name, "NewStateValue": state, "NewStateReason": CANARY,
                   "AlarmDescription": CANARY}
        return {"Records": [{"EventSource": "aws:sns", "Sns": {
            "Type": "Notification", "TopicArn": topic, "MessageId": message_id,
            "Subject": CANARY, "Message": json.dumps(message)}}]}

    def run_alarm(self, event):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            try:
                bridge.alarm_handler(event, None)
                raised = None
            except RuntimeError as exc:
                raised = exc
        self.assertNotIn(CANARY, out.getvalue())
        return raised, [json.loads(line) for line in out.getvalue().splitlines()]

    def test_ignored_without_post(self):
        for event in (
            self.alarm_event(topic=TOPIC),
            self.alarm_event(state="OK"),
            self.alarm_event(state="INSUFFICIENT_DATA"),
            self.alarm_event(name="someone-elses-alarm"),
            self.alarm_event(message_id="NOT-A-UUID"),
            {"Records": []},
            {"Records": [{}, {}]},
            {},
        ):
            raised, lines = self.run_alarm(event)
            self.assertIsNone(raised)
            self.assertEqual(lines[-1]["code"], "ALARM_IGNORED")
        self.assertEqual(self.server.requests, [])

    def test_valid_alarm_posts_constant_body(self):
        for name in sorted(bridge.ALARMS):
            self.server.requests.clear()
            raised, lines = self.run_alarm(self.alarm_event(name=name))
            self.assertIsNone(raised)
            self.assertEqual(lines[-1]["code"], "ALARM_POSTED")
            expected = golden(self.server.host, ALARM_TOKEN, ALARM_KEY,
                              "alarm:11111111-2222-4333-8444-555555555555", event="intake-alarm")
            self.assertEqual(self.server.requests, [expected])

    def test_refused_post_raises_fixed_error(self):
        for reply in ((200, [], b'{"status":"ignored"}'), (500, [], b""), (401, [], b"")):
            self.server.reply = reply
            raised, lines = self.run_alarm(self.alarm_event())
            self.assertIsInstance(raised, RuntimeError)
            self.assertEqual(str(raised), "ALARM_POST_REFUSED")
            self.assertTrue(lines[-1]["code"].startswith("ALARM_POST_REFUSED{"))

    def test_missing_secret_raises(self):
        self.secrets.values["alarm"] = '{"token":"","hmac":""}'
        raised, lines = self.run_alarm(self.alarm_event())
        self.assertEqual(str(raised), "ALARM_POST_REFUSED")
        self.assertEqual(lines[-1]["code"], "CONFIG_FAULT{secret}")
        self.assertEqual(self.server.requests, [])


class TestPolicyDocuments(unittest.TestCase):
    """JSON policy and parameter files: no duplicate keys (jq accepts them), unique Sids."""

    def load_strict(self, path):
        def no_duplicates(pairs):
            keys = [k for k, _ in pairs]
            dupes = sorted({k for k in keys if keys.count(k) > 1})
            self.assertEqual(dupes, [], "%s: duplicate keys %s" % (path.name, dupes))
            return dict(pairs)
        return json.loads(path.read_text(), object_pairs_hook=no_duplicates)

    def test_json_files_are_strict(self):
        files = [ROOT / "policies" / "deployer.json", *sorted((ROOT / "params").glob("*.json")),
                 *sorted((ROOT / "examples").glob("*.json"))]
        for path in files:
            with self.subTest(path=path.name):
                self.load_strict(path)

    def test_deployer_statements_have_unique_sids(self):
        doc = self.load_strict(ROOT / "policies" / "deployer.json")
        sids = [s.get("Sid") for s in doc["Statement"]]
        self.assertNotIn(None, sids)
        self.assertEqual(len(sids), len(set(sids)))

    def test_params_match_template_parameters(self):
        template = (ROOT / "template.src.yaml").read_text()
        params = self.load_strict(ROOT / "params" / "bedrock-us-east-1.json")
        declared = [line.strip()[:-1] for line in template.split("\nParameters:\n", 1)[1].split("\nConditions:", 1)[0]
                    .splitlines() if line.startswith("  ") and not line.startswith("   ") and line.strip().endswith(":")]
        self.assertEqual(sorted(params), sorted(declared))


class TestRender(unittest.TestCase):
    """9. render.py --check passes on a fresh render and fails after a one-byte change."""

    def run_render(self, root, *args):
        return subprocess.run([sys.executable, str(root / "scripts" / "render.py"), "--root", str(root), *args],
                              capture_output=True, text=True)

    def test_check_detects_drift(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            for rel in ("template.src.yaml", "src/bridge.py", "scripts/render.py"):
                (root / rel).parent.mkdir(parents=True, exist_ok=True)
                shutil.copy(ROOT / rel, root / rel)
            self.assertEqual(self.run_render(root).returncode, 0)
            self.assertEqual(self.run_render(root, "--check").returncode, 0)
            code = (root / "src" / "bridge.py").read_bytes()
            (root / "src" / "bridge.py").write_bytes(code.replace(b"ROPE", b"ROPF", 1))
            result = self.run_render(root, "--check")
            self.assertEqual(result.returncode, 1)
            self.assertIn("template.yaml is stale", result.stderr)
            src = (root / "template.src.yaml").read_text().replace("__BRIDGE_PY__", "# gone")
            (root / "template.src.yaml").write_text(src)
            self.assertEqual(self.run_render(root).returncode, 2)

    def test_committed_template_inlines_bridge_verbatim(self):
        self.assertEqual(self.run_render(ROOT, "--check").returncode, 0, "run scripts/render.py")
        rendered = (ROOT / "template.yaml").read_text().splitlines()
        code = (ROOT / "src" / "bridge.py").read_text().splitlines()
        starts = [i + 1 for i, line in enumerate(rendered) if line.strip() == "ZipFile: |"]
        self.assertEqual(len(starts), 2)
        for start in starts:
            indent = rendered[start][: len(rendered[start]) - len(rendered[start].lstrip())]
            block = [line[len(indent):] if line else "" for line in rendered[start:start + len(code)]]
            self.assertEqual(block, code)
        self.assertLessEqual((ROOT / "template.yaml").stat().st_size, 51200)


if __name__ == "__main__":
    unittest.main()
