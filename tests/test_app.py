"""pytest suite for the LogProcessor Lambda — all AWS calls mocked."""
import io
import json
import math
import os
import sys
import types
from pathlib import Path
from unittest.mock import MagicMock

import pytest

# ---------------------------------------------------------------------------
# Import app with boto3.client patched so no clients are created for real.
# ---------------------------------------------------------------------------
SRC = Path(__file__).resolve().parent.parent / "src"
sys.path.insert(0, str(SRC))

import boto3  # noqa: E402

# Mirror the environment variables SAM injects in template.yaml.
os.environ.setdefault("SNS_TOPIC_ARN",
                       "arn:aws:sns:us-east-1:123456789012:log-alerts")
os.environ.setdefault("METRIC_NAMESPACE", "LogMonitoring")
os.environ.setdefault("ERROR_SUMMARY_LIMIT", "5")

s3_mock = MagicMock(name="s3")
sns_mock = MagicMock(name="sns")
cw_mock = MagicMock(name="cloudwatch")


def _fake_client(name, *args, **kwargs):
    return {"s3": s3_mock, "sns": sns_mock, "cloudwatch": cw_mock,
            "dynamodb": MagicMock(name="dynamodb")}[name]


boto3.client = _fake_client

import app  # noqa: E402


@pytest.fixture(autouse=True)
def _reset_mocks():
    for mock in (s3_mock, sns_mock, cw_mock):
        mock.reset_mock()
        mock.reset_mock(side_effect=True)
    sns_mock.publish.return_value = {"MessageId": "fake-id"}
    yield


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _event(bucket="logs-bucket", key="app/2026-09-13.jsonl"):
    return {
        "Records": [
            {
                "eventSource": "aws:s3",
                "eventName": "ObjectCreated:Put",
                "s3": {
                    "bucket": {"name": bucket},
                    "object": {"key": key},
                },
            }
        ]
    }


def _s3_object(lines):
    """Point s3_mock at a fake object whose Body yields the given lines."""
    payload = "\n".join(
        line if isinstance(line, str) else json.dumps(line) for line in lines
    ).encode()
    s3_mock.get_object.return_value = {"Body": io.BytesIO(payload)}


def _metric(metric_name):
    """Return MetricData entries matching metric_name from the last put call."""
    assert cw_mock.put_metric_data.called, "expected put_metric_data to be called"
    _, kwargs = cw_mock.put_metric_data.call_args
    return [m for m in kwargs["MetricData"] if m["MetricName"] == metric_name]


def _rec(severity, msg="boom", service="payments", ts="2026-09-13T02:11:04Z",
        status_code=None, latency_ms=None):
    rec = {"ts": ts, "service": service, "severity": severity, "message": msg}
    if status_code is not None:
        rec["status_code"] = status_code
    if latency_ms is not None:
        rec["latency_ms"] = latency_ms
    return rec


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------
def test_happy_path_errors_detected_sns_sent_once_metrics_emitted():
    _s3_object([
        _rec("INFO", "ok"),
        _rec("ERROR", "card declined"),
        _rec("INFO", "ok"),
        _rec("ERROR", "timeout upstream"),
    ])

    result = app.lambda_handler(_event(), None)

    assert result["statusCode"] == 200
    assert result["filesProcessed"] == 1

    # Exactly one consolidated SNS alert.
    assert sns_mock.publish.call_count == 1
    _, kwargs = sns_mock.publish.call_args
    assert "2 error(s)" in kwargs["Subject"]
    assert "card declined" in kwargs["Message"]
    assert "timeout upstream" in kwargs["Message"]

    # Dimensioned metrics carry Service + LogFile.
    dimmed = [m for m in _metric("ErrorsSeen") if m.get("Dimensions")]
    assert len(dimmed) == 1
    dims = {d["Name"]: d["Value"] for d in dimmed[0]["Dimensions"]}
    assert dims == {"Service": "payments", "LogFile": "2026-09-13.jsonl"}
    assert dimmed[0]["Value"] == 2

    # Undimensioned aggregate exists for the alarm.
    assert any(not m.get("Dimensions") and m["Value"] == 2
               for m in _metric("ErrorsSeen"))

    processed = [m for m in _metric("RecordsProcessed") if m.get("Dimensions")]
    assert processed[0]["Value"] == 4


def test_alert_subject_names_dominant_service():
    # Dominant service is 'search' (3 of 4 records) even though the
    # single error came from 'payments' — the subject names the service
    # whose logs the file mostly contains.
    _s3_object([
        _rec("INFO", "ok", service="search"),
        _rec("ERROR", "card declined", service="payments"),
        _rec("INFO", "ok", service="search"),
        _rec("INFO", "ok", service="search"),
    ])

    app.lambda_handler(_event(), None)

    _, kwargs = sns_mock.publish.call_args
    assert "[search]" in kwargs["Subject"]
    assert "1 error(s)" in kwargs["Subject"]


def test_no_error_file_sends_no_sns_but_still_emits_metrics():
    _s3_object([_rec("INFO", "all good"), _rec("WARN", "slow query")])

    result = app.lambda_handler(_event(), None)

    assert result["filesProcessed"] == 1
    sns_mock.publish.assert_not_called()
    assert _metric("ErrorsSeen")[0]["Value"] in (0,)
    processed = [m for m in _metric("RecordsProcessed") if m.get("Dimensions")]
    assert processed[0]["Value"] == 2


def test_malformed_lines_are_counted_not_fatal():
    _s3_object([
        '{"this is": "not valid json"',
        _rec("ERROR", "disk full", service="storage"),
        "just some plain text",
        _rec("INFO", "fine"),
        '{"severity": "INFO"} trailing junk {{{',
    ])

    result = app.lambda_handler(_event(), None)

    assert result["filesProcessed"] == 1
    # The single ERROR still produced exactly one alert.
    assert sns_mock.publish.call_count == 1
    malformed = [m for m in _metric("MalformedLines") if m.get("Dimensions")]
    assert malformed[0]["Value"] == 3
    processed = [m for m in _metric("RecordsProcessed") if m.get("Dimensions")]
    assert processed[0]["Value"] == 2


def test_many_errors_consolidated_into_one_email_with_overflow_note():
    lines = [_rec("ERROR", f"failure #{i}") for i in range(7)]
    _s3_object(lines)

    app.lambda_handler(_event(), None)

    assert sns_mock.publish.call_count == 1
    _, kwargs = sns_mock.publish.call_args
    body = kwargs["Message"]
    assert "7 error(s)" in kwargs["Subject"]
    # Only the first 5 summaries are listed, with an overflow note.
    assert "failure #4" in body
    assert "failure #5" not in body
    assert "+2 more error(s)" in body


@pytest.fixture
def alert_table(monkeypatch):
    """Keep the fake table across invocations, including failed attempts."""
    from botocore.exceptions import ClientError

    items = {}
    table = MagicMock()

    def put_item(Item, ExpressionAttributeValues, **kwargs):
        key = Item["AlertId"]["S"]
        old = items.get(key)
        now = ExpressionAttributeValues.get(":now")
        if now:
            assert kwargs["ReturnValuesOnConditionCheckFailure"] == "ALL_OLD"
            assert kwargs["ConditionExpression"] == (
                "attribute_not_exists(AlertId) OR ExpiresAt <= :now"
            )
        if now and old and int(old["ExpiresAt"]["N"]) > int(now["N"]):
            raise ClientError({
                "Error": {"Code": "ConditionalCheckFailedException"},
                "Item": old,
            }, "PutItem")
        if not now:
            assert old["ClaimId"] == ExpressionAttributeValues[":claim"]
        items[key] = Item

    def delete_item(Key, ExpressionAttributeValues, **kwargs):
        old = items.pop(Key["AlertId"]["S"])
        assert old["ClaimId"] == ExpressionAttributeValues[":claim"]

    table.put_item.side_effect = put_item
    table.delete_item.side_effect = delete_item
    monkeypatch.setattr(app, "ALERT_TABLE", "test-alerts")
    monkeypatch.setattr(app, "dynamodb", table)
    return items


def test_retry_of_failed_second_file_sends_first_alert_once(alert_table):
    event = _event(key="app/first.jsonl")
    event["Records"][0]["s3"]["object"]["versionId"] = "v1"
    event["Records"].extend(_event(key="app/second.jsonl")["Records"])

    def read(Key, **kwargs):
        if Key == "app/second.jsonl":
            raise RuntimeError("read failed")
        return {"Body": io.BytesIO(json.dumps(_rec("ERROR")).encode())}

    s3_mock.get_object.side_effect = read
    for _ in range(3):
        with pytest.raises(RuntimeError, match="read failed"):
            app.lambda_handler(event, None)

    assert sns_mock.publish.call_count == 1
    assert sum(c.kwargs["Key"] == "app/second.jsonl"
               for c in s3_mock.get_object.call_args_list) == 3
    assert s3_mock.get_object.call_args_list[0].kwargs["VersionId"] == "v1"


@pytest.mark.parametrize("identity", ["versionId", "sequencer"])
def test_overwrites_are_distinct_and_expired_items_do_not_block(alert_table, identity):
    event = _event()
    for value in ("A", "A", "B"):
        event["Records"][0]["s3"]["object"][identity] = value
        _s3_object([_rec("ERROR")])
        app.lambda_handler(event, None)
    assert sns_mock.publish.call_count == 2
    for item in alert_table.values():
        item["ExpiresAt"] = {"N": "0"}
    _s3_object([_rec("ERROR")])
    app.lambda_handler(event, None)
    assert sns_mock.publish.call_count == 3


def test_failed_publish_releases_claim_for_retry(alert_table):
    event = _event()
    event["Records"][0]["s3"]["object"]["sequencer"] = "AA"
    sns_mock.publish.side_effect = [RuntimeError("SNS throttled"), {}]
    _s3_object([_rec("ERROR")])
    with pytest.raises(RuntimeError, match="SNS throttled"):
        app.lambda_handler(event, None)
    assert not alert_table
    for _ in range(2):
        _s3_object([_rec("ERROR")])
        app.lambda_handler(event, None)
    assert sns_mock.publish.call_count == 2


def test_in_flight_claim_requests_retry_instead_of_publishing_twice(alert_table):
    from botocore.exceptions import ClientError

    event = _event()
    event["Records"][0]["s3"]["object"].update(versionId="null", sequencer="BA")
    context = MagicMock()
    context.get_remaining_time_in_millis.return_value = 30000
    _s3_object([_rec("ERROR")])

    def concurrent_publish(**kwargs):
        _s3_object([_rec("ERROR")])
        with pytest.raises(ClientError, match="ConditionalCheckFailedException"):
            app.lambda_handler(event, context)

    sns_mock.publish.side_effect = concurrent_publish
    app.lambda_handler(event, context)
    assert sns_mock.publish.call_count == 1
    assert "VersionId" not in s3_mock.get_object.call_args.kwargs


def test_event_without_revision_does_not_hide_later_alerts(alert_table):
    for _ in range(2):
        _s3_object([_rec("ERROR")])
        app.lambda_handler(_event(), None)
    assert sns_mock.publish.call_count == 2
    assert not alert_table


def test_sns_failure_raises_for_retry():
    _s3_object([_rec("ERROR", "kaboom")])
    sns_mock.publish.side_effect = RuntimeError("SNS throttled")

    with pytest.raises(RuntimeError):
        app.lambda_handler(_event(), None)


def test_s3_read_failure_raises_for_retry():
    from botocore.exceptions import ClientError
    s3_mock.get_object.side_effect = ClientError(
        {"Error": {"Code": "AccessDenied", "Message": "denied"}},
        "GetObject",
    )

    with pytest.raises(ClientError):
        app.lambda_handler(_event(), None)

    sns_mock.publish.assert_not_called()


def test_non_jsonl_suffix_is_skipped_quietly():
    result = app.lambda_handler(_event(key="app/report.csv"), None)

    assert result["filesProcessed"] == 0
    s3_mock.get_object.assert_not_called()
    sns_mock.publish.assert_not_called()
    cw_mock.put_metric_data.assert_not_called()


def test_url_encoded_key_is_decoded():
    _s3_object([_rec("INFO", "fine")])

    app.lambda_handler(_event(key="app/my+log%20file.jsonl"), None)

    _, kwargs = s3_mock.get_object.call_args
    assert kwargs["Key"] == "app/my log file.jsonl"


def test_template_yaml_smoke_check():
    import yaml

    # CloudFormation intrinsic tags (!Ref, !Sub, ...) have no YAML
    # constructor; map them to plain scalars/sequences/mappings.
    def _unknown(loader, tag_suffix, node):
        if isinstance(node, yaml.ScalarNode):
            return loader.construct_scalar(node)
        if isinstance(node, yaml.SequenceNode):
            return loader.construct_sequence(node)
        return loader.construct_mapping(node)

    yaml.SafeLoader.add_multi_constructor("", _unknown)

    template_path = Path(__file__).resolve().parent.parent / "template.yaml"
    with open(template_path) as fh:
        template = yaml.safe_load(fh)

    resources = template["Resources"]
    for name in ("LogsBucket", "LogProcessor", "AlertsTopic", "ErrorSpikeAlarm",
                 "LogMonitoringDashboard"):
        assert name in resources, f"missing resource {name}"

    fn_props = resources["LogProcessor"]["Properties"]
    assert fn_props["Handler"] == "app.lambda_handler"
    env = fn_props["Environment"]["Variables"]
    assert "SNS_TOPIC_ARN" in env and "METRIC_NAMESPACE" in env
    assert env["ALERT_TABLE"] == "AlertDeliveries"
    assert env["ALERT_DEDUP_SECONDS"] == "86400"
    table = resources["AlertDeliveries"]["Properties"]
    assert table["TimeToLiveSpecification"] == {"Enabled": True, "AttributeName": "ExpiresAt"}
    assert table["KeySchema"] == [{"AttributeName": "AlertId", "KeyType": "HASH"}]
    # Detector thresholds are configurable via environment variables.
    assert env["FIVEXX_THRESHOLD"] == "5"
    assert env["ERROR_RATE_THRESHOLD"] == "0.10"
    assert env["LATENCY_P99_THRESHOLD_MS"] == "2000"

    # The dashboard graphs the pipeline's metrics.
    dashboard_body = json.dumps(
        resources["LogMonitoringDashboard"]["Properties"]["DashboardBody"])
    for metric in ("ErrorsSeen", "ServerErrors5xx", "ErrorRate", "LatencyP99"):
        assert metric in dashboard_body, f"dashboard missing {metric}"

    policies = fn_props["Policies"][0]["Statement"]
    actions = {a for stmt in policies for a in stmt["Action"]}
    for needed in ("s3:GetObject", "sns:Publish", "cloudwatch:PutMetricData"):
        assert needed in actions, f"missing IAM action {needed}"

    bucket_props = resources["LogsBucket"]["Properties"]
    assert bucket_props["VersioningConfiguration"]["Status"] == "Enabled"
    assert bucket_props["PublicAccessBlockConfiguration"]["BlockPublicAcls"] is True

    alarm = resources["ErrorSpikeAlarm"]["Properties"]
    assert alarm["MetricName"] == "ErrorsSeen"
    assert alarm["Period"] == 300
    assert len(alarm["AlarmActions"]) == 1


# ---------------------------------------------------------------------------
# New detectors: 5xx spike, error-rate threshold, latency p99 threshold
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("status", ["1e999", '"Infinity"', '"NaN"'])
def test_invalid_status_does_not_hide_later_error(status):
    line = '{"severity": "INFO", "status": ' + status + '}'
    _s3_object([line, _rec("ERROR", "upstream timeout", status_code=504)])

    result = app._process_object("logs-bucket", "app/2026-09-13.jsonl")

    assert app._status_code(json.loads(line)) is None
    assert result["fivexx"] == 1
    assert sns_mock.publish.call_count == 1
    assert "upstream timeout" in sns_mock.publish.call_args.kwargs["Message"]


def test_fivexx_spike_detector_fires_alert_without_error_severity():
    # 6 responses with 5xx status, all marked INFO — the 5xx detector
    # (default threshold 5) must still raise an alert.
    _s3_object([_rec("INFO", f"req {i}", status_code=503)
                for i in range(6)])

    result = app._process_object("logs-bucket", "app/2026-09-13.jsonl")

    assert result["fivexx"] == 6
    assert [f["detector"] for f in result["findings"]] == ["5xx_spike"]

    assert sns_mock.publish.call_count == 1
    _, kwargs = sns_mock.publish.call_args
    assert "[5xx_spike]" in kwargs["Subject"]
    assert "5xx_spike" in kwargs["Message"]
    assert "6 responses with 5xx status" in kwargs["Message"]

    fivexx = [m for m in _metric("ServerErrors5xx") if m.get("Dimensions")]
    assert fivexx[0]["Value"] == 6
    assert any(not m.get("Dimensions") and m["Value"] == 6
               for m in _metric("ServerErrors5xx"))


def test_fivexx_detector_stays_quiet_below_threshold():
    _s3_object([_rec("INFO", f"req {i}", status_code=503) for i in range(4)]
               + [_rec("INFO", "ok", status_code=200)])

    result = app._process_object("logs-bucket", "app/2026-09-13.jsonl")

    assert result["fivexx"] == 4
    assert result["findings"] == []
    sns_mock.publish.assert_not_called()


def test_error_rate_detector_fires_on_high_error_fraction():
    lines = ([_rec("ERROR", f"bad {i}") for i in range(3)]
             + [_rec("INFO", f"ok {i}") for i in range(17)])
    _s3_object(lines)

    result = app._process_object("logs-bucket", "app/2026-09-13.jsonl")

    assert result["error_rate"] == pytest.approx(0.15)
    assert "error_rate" in [f["detector"] for f in result["findings"]]

    _, kwargs = sns_mock.publish.call_args
    assert "[error_rate]" in kwargs["Subject"]
    assert "error rate 15.0%" in kwargs["Message"]

    rate = [m for m in _metric("ErrorRate") if m.get("Dimensions")]
    assert rate[0]["Value"] == pytest.approx(0.15)


def test_error_rate_detector_stays_quiet_below_threshold():
    lines = [_rec("ERROR", "one bad")] + [_rec("INFO", f"ok {i}")
                                          for i in range(19)]
    _s3_object(lines)

    result = app._process_object("logs-bucket", "app/2026-09-13.jsonl")

    assert result["findings"] == []


def test_latency_p99_detector_fires_and_emits_metric():
    lines = ([_rec("INFO", f"ok {i}", latency_ms=100) for i in range(9)]
             + [_rec("ERROR", "slow", latency_ms=5000)])
    _s3_object(lines)

    result = app._process_object("logs-bucket", "app/2026-09-13.jsonl")

    assert result["latency_p99"] == 5000
    assert "latency_p99" in [f["detector"] for f in result["findings"]]

    _, kwargs = sns_mock.publish.call_args
    assert "[latency_p99]" in kwargs["Subject"]
    assert "p99 latency 5,000 ms" in kwargs["Message"]

    p99 = [m for m in _metric("LatencyP99") if m.get("Dimensions")]
    assert p99[0]["Value"] == 5000
    assert p99[0]["Unit"] == "Milliseconds"
    assert any(not m.get("Dimensions") for m in _metric("LatencyP99"))


@pytest.mark.parametrize("latency", [
    "Infinity", "-Infinity", "NaN", math.inf, -math.inf, math.nan,
    pytest.param(10**400, id="overflowing-integer"),
])
def test_unusable_latency_is_not_counted(latency):
    findings, stats = app._detect([
        _rec("INFO", latency_ms=latency),
        _rec("INFO", latency_ms=125),
    ])

    assert findings == []
    assert stats["latency_samples"] == 1
    assert stats["latency_p99"] == 125


def test_unusable_primary_latency_allows_duration_fallback():
    assert app._latency_ms({"latency_ms": "Infinity", "duration_ms": 125}) == 125


@pytest.mark.parametrize("latency_json", ['"Infinity"', "1e400"])
def test_unusable_latency_does_not_drop_file_metrics(latency_json):
    _s3_object([
        '{"severity":"INFO","status":503,"latency_ms":' + latency_json + '}',
        _rec("INFO", status_code=200, latency_ms=125),
        "malformed log line",
    ])
    accepted = []

    def put_metric_data(*, Namespace, MetricData):
        if any(not math.isfinite(metric["Value"]) for metric in MetricData):
            raise ValueError("non-finite metric value")
        accepted.extend(MetricData)

    cw_mock.put_metric_data.side_effect = put_metric_data
    result = app.lambda_handler(_event(), None)

    assert result["filesProcessed"] == 1
    cw_mock.put_metric_data.assert_called_once()
    assert {m["MetricName"]: m["Value"] for m in accepted if m.get("Dimensions")} == {
        "ErrorsSeen": 0,
        "RecordsProcessed": 2,
        "MalformedLines": 1,
        "ServerErrors5xx": 1,
        "ErrorRate": 0.0,
        "LatencyP99": 125,
    }
    assert [m["Value"] for m in accepted if m["MetricName"] == "LatencyP99"] == [125, 125]
    sns_mock.publish.assert_not_called()


@pytest.mark.parametrize("sample", [{}, {"latency_ms": "Infinity"}])
def test_no_latency_samples_means_no_latency_metric(sample):
    _s3_object([_rec("INFO", "ok", **sample), _rec("INFO", "fine")])

    app.lambda_handler(_event(), None)

    assert cw_mock.put_metric_data.called
    _, kwargs = cw_mock.put_metric_data.call_args
    names = {m["MetricName"] for m in kwargs["MetricData"]}
    assert "LatencyP99" not in names


def test_detector_thresholds_read_from_env_with_bad_value_fallback():
    import importlib
    import os as _os

    old = dict(_os.environ)
    try:
        _os.environ["FIVEXX_THRESHOLD"] = "not-a-number"
        _os.environ["ERROR_RATE_THRESHOLD"] = "12"
        _os.environ["LATENCY_P99_THRESHOLD_MS"] = ""
        importlib.reload(app)
        assert app.FIVEXX_THRESHOLD == 5  # bad value -> default
        assert app.ERROR_RATE_THRESHOLD == 12.0  # valid value honored
        assert app.LATENCY_P99_THRESHOLD_MS == 2000.0  # empty -> default
    finally:
        _os.environ.clear()
        _os.environ.update(old)
        importlib.reload(app)


def test_generate_sample_logs_produces_valid_demo_file(tmp_path):
    import subprocess

    script = (Path(__file__).resolve().parent.parent
              / "scripts" / "generate_sample_logs.py")
    out = tmp_path / "demo.jsonl"
    proc = subprocess.run(
        [sys.executable, str(script), "--records", "100", "--burst-size", "20",
         "--seed", "1", "--output", str(out)],
        capture_output=True, text=True, timeout=60)
    assert proc.returncode == 0, proc.stderr

    rows = [json.loads(line) for line in out.read_text().splitlines()]
    assert len(rows) == 100
    for row in rows:
        assert {"ts", "service", "severity", "status_code", "latency_ms",
                "message", "request_id"} <= set(row)

    errors = sum(1 for r in rows if r["severity"] == "ERROR")
    fivexx = sum(1 for r in rows if 500 <= r["status_code"] < 600)
    # The injected burst (20 records, mostly errors) must be visible.
    assert errors >= 10
    assert fivexx >= 10
    # Timestamps are monotonic and ISO-8601.
    assert [r["ts"] for r in rows] == sorted(r["ts"] for r in rows)


def test_higher_severities_count_in_metrics_and_consolidated_alert():
    levels = ["critical", "FATAL", "ALERT", "EMERGENCY"]
    _s3_object([_rec(level, f"failure {level}") for level in levels] + [_rec("WARN", "slow")])
    app.lambda_handler(_event(), None)

    assert next(m for m in _metric("ErrorsSeen") if m.get("Dimensions"))["Value"] == 4
    assert next(m for m in _metric("ErrorRate") if m.get("Dimensions"))["Value"] == pytest.approx(0.8)
    sns_mock.publish.assert_called_once()
    alert = sns_mock.publish.call_args.kwargs
    assert "4 error(s)" in alert["Subject"]
    for level in levels:
        assert f"failure {level}" in alert["Message"]
