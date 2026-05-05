try:
    from prometheus_client import Counter, Histogram
except ImportError:  # pragma: no cover - optional dependency
    Counter = Histogram = None


if Counter and Histogram:
    events_processed_total = Counter(
        "iot_events_processed_total",
        "Total number of IoT events processed.",
        ["device_type", "status"],
    )
    processing_latency_seconds = Histogram(
        "iot_processing_latency_seconds",
        "End-to-end processing latency for IoT events.",
    )
else:
    events_processed_total = None
    processing_latency_seconds = None
