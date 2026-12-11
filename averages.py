import logging
from datetime import datetime, timedelta, timezone

from quixstreams import Application

logger = logging.getLogger(__name__)


def to_summary(window, key, timestamp, headers):
    return {
        "city": key,
        "avg_temperature_c": round(window["value"], 2),
        "window_start": datetime.fromtimestamp(window["start"] / 1000, timezone.utc).isoformat(),
        "window_end": datetime.fromtimestamp(window["end"] / 1000, timezone.utc).isoformat(),
    }


def main():
    app = Application(
        broker_address="localhost:9092",
        loglevel="INFO",
        auto_offset_reset="earliest",
        consumer_group="weather_averages",
    )
    input_topic = app.topic("weather_data_demo", key_deserializer="str")
    output_topic = app.topic("weather_avg_10s", key_serializer="str")

    sdf = app.dataframe(input_topic)
    sdf = sdf.apply(lambda reading: reading["temperature_c"])
    sdf = sdf.tumbling_window(duration_ms=timedelta(seconds=10)).mean().final()
    sdf = sdf.apply(to_summary, metadata=True)
    sdf = sdf.update(lambda summary: logger.info("window %s", summary))
    sdf.to_topic(output_topic)

    app.run()


if __name__ == "__main__":
    logging.basicConfig(level="INFO")
    main()
