"""Unit tests for the helpers of verify_results.py (standard library only, no S3 needed).

Run from the root of the repository:
  python3 -m unittest discover -s src/verify -v
"""

import csv
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from verify_results import MODES, digits, mode_of  # noqa: E402

SEED = HERE.parent / "dbt_accidents" / "seeds" / "ref_catv.csv"


class DigitsTest(unittest.TestCase):
    def test_non_breaking_spaces_are_removed(self):
        # Raw ids contain non-breaking spaces, e.g. "203\xa0988\xa0539"
        self.assertEqual(digits("203\xa0988\xa0539"), "203988539")

    def test_plain_id_is_unchanged(self):
        self.assertEqual(digits("202400000001"), "202400000001")


class ModeOfTest(unittest.TestCase):
    catv_by_vehicle = {"1": 1, "2": 7, "3": 50, "4": 99}

    def user(self, catu, vehicle):
        return {"catu": catu, "id_vehicule": vehicle}

    def test_pedestrian_wins_over_vehicle(self):
        # catu = 3: the vehicle attached to a pedestrian is the one that hit him
        self.assertEqual(mode_of(self.user(" 3", "2"), self.catv_by_vehicle), "Pieton")

    def test_modes_from_vehicle_category(self):
        self.assertEqual(mode_of(self.user("1", "1"), self.catv_by_vehicle), "Velo")
        self.assertEqual(mode_of(self.user("1", "2"), self.catv_by_vehicle), "VL/VU")
        self.assertEqual(mode_of(self.user("2", "3"), self.catv_by_vehicle), "EDP")

    def test_unknown_category_or_vehicle_is_other(self):
        self.assertEqual(mode_of(self.user("1", "4"), self.catv_by_vehicle), "Autre")
        self.assertEqual(mode_of(self.user("1", "999"), self.catv_by_vehicle), "Autre")


class MappingAgreesWithSeedTest(unittest.TestCase):
    """The Python mapping is written independently from the dbt seed: both must agree."""

    def test_same_mode_for_every_category(self):
        with SEED.open(newline="", encoding="utf-8") as f:
            seed = {int(r["catv"]): r["mode"] for r in csv.DictReader(f)}
        for catv, mode in seed.items():
            python_mode = next((m for m, codes in MODES.items() if catv in codes), "Autre")
            self.assertEqual(python_mode, mode, f"catv {catv}")


if __name__ == "__main__":
    unittest.main()
