import logging

from quixstreams import Application

logger = logging.getLogger(__name__)


def add_fahrenheit(reading):
    return {**reading, "temperature_f": round(reading["temperature_c"] * 9 / 5 + 32, 1)}


def is_alert(reading):
    return reading["temperature_c"] < 0 or reading["wind_kmh"] > 50


def main():
    app = Application(
        broker_address="localhost:9092",
        loglevel="INFO",
        auto_offset_reset="earliest",
        consumer_group="weather_processor",
    )
    input_topic = app.topic("weather_data_demo", key_deserializer="str")
    output_topic = app.topic("weather_enriched", key_serializer="str")
    alerts_topic = app.topic("weather_alerts", key_serializer="str")

    sdf = app.dataframe(input_topic)
    sdf = sdf.apply(add_fahrenheit)
    sdf = sdf.update(lambda reading: logger.info("processed %s", reading))
    sdf.to_topic(output_topic)

    alerts = sdf.filter(is_alert)
    alerts = alerts.update(lambda reading: logger.warning("ALERT %s", reading))
    alerts.to_topic(alerts_topic)

    app.run()


if __name__ == "__main__":
    logging.basicConfig(level="INFO")
    main()
