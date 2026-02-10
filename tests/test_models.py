"""Tests for the Employee data model."""

import unittest
from datetime import date

from src.models.employee import Employee


class TestEmployee(unittest.TestCase):
    """Test the Employee dataclass and its utility methods."""

    def test_create_employee(self):
        emp = Employee(name="Alice", age=30, birthday=date(1994, 5, 15))
        self.assertEqual(emp.name, "Alice")
        self.assertEqual(emp.age, 30)
        self.assertEqual(emp.birthday, date(1994, 5, 15))

    def test_to_dict(self):
        emp = Employee(name="Bob", age=25, birthday=date(1999, 1, 1))
        result = emp.to_dict()
        self.assertEqual(result["name"], "Bob")
        self.assertEqual(result["age"], 25)
        self.assertEqual(result["birthday"], "1999-01-01")

    def test_to_dict_no_birthday(self):
        emp = Employee(name="Charlie", age=40)
        result = emp.to_dict()
        self.assertIsNone(result["birthday"])

    def test_from_csv(self):
        emp = Employee.from_csv("Alice,30,1994-05-15")
        self.assertEqual(emp.name, "Alice")
        self.assertEqual(emp.age, 30)
        self.assertEqual(emp.birthday, date(1994, 5, 15))

    def test_from_csv_no_birthday(self):
        emp = Employee.from_csv("Dave,35")
        self.assertEqual(emp.name, "Dave")
        self.assertEqual(emp.age, 35)
        self.assertIsNone(emp.birthday)

    def test_from_csv_custom_delimiter(self):
        emp = Employee.from_csv("Eve\t28\t1996-03-20", delimiter="\t")
        self.assertEqual(emp.name, "Eve")
        self.assertEqual(emp.age, 28)


if __name__ == "__main__":
    unittest.main()
