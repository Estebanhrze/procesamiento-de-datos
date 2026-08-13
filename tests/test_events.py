from datetime import datetime
import unittest

from src.events import create_sensors, validate_event


class EventTests(unittest.TestCase):
    def test_create_sensor_event_matches_contract(self):
        sensor = create_sensors(1)[0]
        event = sensor.next_event()
        self.assertEqual([], validate_event(event))
        self.assertEqual(sensor.sensor_id, event["sensor_id"])
        datetime.fromisoformat(event["timestamp"])

    def test_rejects_missing_temperature(self):
        event = create_sensors(1)[0].next_event()
        event.pop("temperature")
        self.assertTrue(validate_event(event))

    def test_rejects_impossible_humidity(self):
        event = create_sensors(1)[0].next_event()
        event["humidity"] = 150
        self.assertIn("humedad fuera de rango", validate_event(event))

    def test_sensor_count_must_be_positive(self):
        with self.assertRaises(ValueError):
            create_sensors(0)


if __name__ == "__main__":
    unittest.main()

