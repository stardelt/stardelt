"""Tests for the shared Delta lineage helper and the copy location validator."""

import importlib.util
import sys
import unittest
from pathlib import Path

IMAGES = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(IMAGES))

import delta_lineage  # noqa: E402


class MigratedFromTest(unittest.TestCase):
    def test_property_name(self):
        self.assertEqual(delta_lineage.MIGRATED_FROM, "stardelt.migrated-from")


class SqlStringLiteralTest(unittest.TestCase):
    def test_plain_location(self):
        self.assertEqual(
            delta_lineage.sql_string_literal("s3://bucket/plain"),
            "'s3://bucket/plain'",
        )

    def test_quote_stays_inside_one_literal(self):
        value = delta_lineage.sql_string_literal("s3://bucket/x' = 'y")
        self.assertEqual(value, "'s3://bucket/x\\' = \\'y'")
        self.assertTrue(value.startswith("'") and value.endswith("'"))
        self.assertNotIn("='", value)

    def test_trailing_backslash_is_doubled(self):
        value = delta_lineage.sql_string_literal("s3://bucket/c\\")
        self.assertEqual(value, "'s3://bucket/c\\\\'")
        self.assertTrue(value.endswith("\\\\'"))


class CopyLocationValidatorTest(unittest.TestCase):
    def test_parse_location_refuses_hostile_locations(self):
        path = IMAGES / "delta-copy" / "copy_args.py"
        spec = importlib.util.spec_from_file_location("copy_args_by_path", path)
        copy_args = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(copy_args)
        for value in (
            "s3://bucket/a'b",
            "s3://bucket/a\\b",
            "s3://bucket/a;b",
            "s3://bucket/a b",
        ):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    copy_args.parse_location(value)


if __name__ == "__main__":
    unittest.main()
