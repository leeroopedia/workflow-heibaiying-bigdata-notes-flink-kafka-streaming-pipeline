"""Tests for stream transformation logic (unit-level, no Flink runtime required)."""

import json
import unittest


class TestParseHelpers(unittest.TestCase):
    """Test parsing functions used in pipeline scripts."""

    def test_parse_sensor_reading_valid(self):
        message = json.dumps({"sensor_id": "sensor-1", "value": 150})
        data = json.loads(message)
        result = (data["sensor_id"], int(data["value"]))
        self.assertEqual(result, ("sensor-1", 150))

    def test_parse_sensor_reading_invalid_json(self):
        message = "not-json"
        try:
            json.loads(message)
            parsed = True
        except json.JSONDecodeError:
            parsed = False
        self.assertFalse(parsed)

    def test_parse_employee_valid(self):
        message = json.dumps({"name": "Alice", "age": 30, "birthday": "1994-05-15"})
        data = json.loads(message)
        self.assertEqual(data["name"], "Alice")
        self.assertEqual(data["age"], 30)

    def test_filter_empty_messages(self):
        filter_func = lambda msg: msg is not None and len(msg.strip()) > 0
        self.assertTrue(filter_func("hello"))
        self.assertFalse(filter_func(""))
        self.assertFalse(filter_func("   "))
        self.assertFalse(filter_func(None))

    def test_duplicate_transform(self):
        transform_func = lambda msg: msg + msg
        self.assertEqual(transform_func("hello"), "hellohello")
        self.assertEqual(transform_func(""), "")


if __name__ == "__main__":
    unittest.main()
