import logging
import random
import time
from datetime import datetime, timezone

from quixstreams import Application

logger = logging.getLogger(__name__)

CITIES = {
    "Bialystok": -2.0,
    "Warszawa": 1.0,
    "Krakow": 2.5,
    "Gdansk": 0.5,
}


def next_reading(city, state):
    state[city] += random.uniform(-0.8, 0.8)
    return {
        "city": city,
        "temperature_c": round(state[city], 1),
        "humidity": random.randint(60, 99),
        "wind_kmh": round(random.uniform(0, 70), 1),
        "measured_at": datetime.now(timezone.utc).isoformat(),
    }


def main():
    app = Application(broker_address="localhost:9092", loglevel="INFO")
    topic = app.topic("weather_data_demo", key_serializer="str", value_serializer="json")
    state = dict(CITIES)

    with app.get_producer() as producer:
        while True:
            city = random.choice(list(CITIES))
            reading = next_reading(city, state)
            message = topic.serialize(key=city, value=reading)
            producer.produce(topic=topic.name, key=message.key, value=message.value)
            logger.info("sent %s", reading)
            time.sleep(0.5)


if __name__ == "__main__":
    logging.basicConfig(level="INFO")
    try:
        main()
    except KeyboardInterrupt:
        pass
