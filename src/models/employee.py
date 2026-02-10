"""
Employee data model used in the streaming pipeline examples.

Reference:
    Translated from bean/Employee.java in BigData-Notes.
"""

from dataclasses import dataclass
from datetime import date
from typing import Optional


@dataclass
class Employee:
    """Represents an employee record flowing through the pipeline.

    Attributes:
        name: Employee name.
        age: Employee age.
        birthday: Employee date of birth.
    """

    name: str
    age: int
    birthday: Optional[date] = None

    def to_dict(self) -> dict:
        """Convert to a dictionary suitable for JDBC sink insertion.

        Returns:
            Dict with keys 'name', 'age', 'birthday'.
        """
        return {
            "name": self.name,
            "age": self.age,
            "birthday": self.birthday.isoformat() if self.birthday else None,
        }

    @staticmethod
    def from_csv(line: str, delimiter: str = ",") -> "Employee":
        """Parse an Employee from a delimited string.

        Args:
            line: Input string in format "name,age,birthday".
            delimiter: Field delimiter character.

        Returns:
            An Employee instance.

        Example:
            >>> Employee.from_csv("Alice,30,1994-05-15")
            Employee(name='Alice', age=30, birthday=datetime.date(1994, 5, 15))
        """
        parts = line.strip().split(delimiter)
        name = parts[0].strip()
        age = int(parts[1].strip())
        birthday = None
        if len(parts) > 2 and parts[2].strip():
            birthday = date.fromisoformat(parts[2].strip())
        return Employee(name=name, age=age, birthday=birthday)
