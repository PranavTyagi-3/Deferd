import io
import json
import logging

from deferd import metrics as m
from deferd.log import JsonFormatter, configure_logging


def test_metrics_are_recorded() -> None:
    metrics = m.Metrics()
    metrics.inc(m.JOBS_FINISHED, labels={"state": "succeeded"})
    metrics.inc(m.JOBS_FINISHED, 2, labels={"state": "succeeded"})
    metrics.set(m.JOBS_PENDING, 7)
    metrics.observe(m.JOB_LATENESS, 0.5)
    metrics.observe(m.JOB_LATENESS, 1.5)
    assert metrics.counter(m.JOBS_FINISHED, {"state": "succeeded"}) == 3
    assert metrics.counter(m.JOBS_FINISHED, {"state": "dead"}) == 0
    assert metrics.gauge(m.JOBS_PENDING) == 7
    assert metrics.gauge(m.MEMBERS) is None
    assert metrics.observations(m.JOB_LATENESS) == [0.5, 1.5]


def test_label_order_does_not_matter() -> None:
    metrics = m.Metrics()
    metrics.inc("x_total", labels={"a": "1", "b": "2"})
    assert metrics.counter("x_total", {"b": "2", "a": "1"}) == 1


def test_render_prometheus_text() -> None:
    metrics = m.Metrics()
    metrics.inc(m.JOBS_FINISHED, labels={"state": "dead"})
    metrics.set(m.MEMBERS, 3, {"state": "alive"})
    metrics.observe(m.JOB_LATENESS, 2.0)
    metrics.inc("odd_total", labels={"why": 'a "quoted" \\ value'})
    text = metrics.render().decode()
    assert 'deferd_jobs_finished_total{state="dead"} 1.0' in text
    assert 'deferd_members{state="alive"} 3' in text
    assert "deferd_job_lateness_seconds_sum 2.0" in text
    assert "deferd_job_lateness_seconds_count 1" in text
    assert 'odd_total{why="a \\"quoted\\" \\\\ value"} 1.0' in text


def test_observations_stay_bounded() -> None:
    metrics = m.Metrics()
    for i in range(10_050):
        metrics.observe("x", i)
    assert len(metrics.observations("x")) == 10_000
    assert metrics.observations("x")[-1] == 10_049


def capture(formatter: logging.Formatter) -> tuple[logging.Logger, io.StringIO]:
    buf = io.StringIO()
    handler = logging.StreamHandler(buf)
    handler.setFormatter(formatter)
    logger = logging.getLogger("deferd.test.capture")
    logger.handlers = [handler]
    logger.setLevel(logging.DEBUG)
    logger.propagate = False
    return logger, buf


def test_json_lines() -> None:
    logger, buf = capture(JsonFormatter())
    logger.info("fired %s", "now")
    row = json.loads(buf.getvalue())
    assert row["message"] == "fired now"
    assert row["level"] == "INFO"
    assert row["logger"] == "deferd.test.capture"
    assert row["timestamp"].endswith("+00:00")


def test_json_lines_include_the_exception() -> None:
    logger, buf = capture(JsonFormatter())
    try:
        raise ValueError("boom")
    except ValueError:
        logger.exception("failed")
    assert "ValueError: boom" in json.loads(buf.getvalue())["exception"]


def test_configure_logging_replaces_its_handler() -> None:
    configure_logging("DEBUG", as_json=True)
    configure_logging("WARNING")
    logger = logging.getLogger("deferd")
    assert len(logger.handlers) == 1
    assert logger.level == logging.WARNING
    assert not isinstance(logger.handlers[0].formatter, JsonFormatter)
