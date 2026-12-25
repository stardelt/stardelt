"""Tests for the delta-copy argument validation and base-digest twin."""

import re
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import copy_args  # noqa: E402


class ParseTargetTest(unittest.TestCase):
    def test_accepts_catalog_namespace_table(self):
        self.assertEqual(
            copy_args.parse_target("warehouse.gold.events"),
            ("warehouse", "gold", "events"),
        )

    def test_accepts_digits_dashes_and_underscores(self):
        self.assertEqual(
            copy_args.parse_target("fleet_de3.orders-2026.v1"),
            ("fleet_de3", "orders-2026", "v1"),
        )

    def test_refuses_wrong_shape(self):
        for value in ("a.b", "a.b.c.d", ".b.c", "a..c"):
            with self.subTest(value=value):
                with self.assertRaisesRegex(
                    ValueError,
                    r"^the target must be <catalog>\.<namespace>\.<table>$",
                ):
                    copy_args.parse_target(value)

    def test_refuses_hostile_values(self):
        for value in ("a.b.`c`", "a.b.c;DROP TABLE x", "a.b.c DROP", "a.b.c'", "a.b.c\n"):
            with self.subTest(value=value):
                with self.assertRaisesRegex(
                    ValueError,
                    "^target names may only be letters, digits, underscore or dash$",
                ):
                    copy_args.parse_target(value)

    def test_refuses_non_strings(self):
        for value in (None, 42, b"a.b.c", ["a", "b", "c"]):
            with self.subTest(value=value):
                with self.assertRaisesRegex(
                    ValueError,
                    r"^the target must be <catalog>\.<namespace>\.<table>$",
                ):
                    copy_args.parse_target(value)


class ParseLocationTest(unittest.TestCase):
    def test_accepts_s3_location(self):
        self.assertEqual(
            copy_args.parse_location("s3://warehouse/delta/orders"),
            "s3://warehouse/delta/orders",
        )

    def test_strips_one_trailing_slash(self):
        self.assertEqual(
            copy_args.parse_location("s3://warehouse/delta/orders/"),
            "s3://warehouse/delta/orders",
        )

    def test_refuses_bad_locations(self):
        for value in (
            "s3://bucket",
            "s3://Bucket/x",
            "s3://bucket/a b",
            "s3://bucket/a'b",
            "s3://bucket/a;b",
            "s3://bucket/a\n",
            "s3://bucket/a\r\n",
            "s3://bucket/a\\b",
            "s3://bucket/a\\",
            "s3://bucket/" + "a" * 441,
        ):
            with self.subTest(value=value):
                with self.assertRaisesRegex(
                    ValueError,
                    r"^the location must be an s3://<bucket>/<prefix> URI$",
                ):
                    copy_args.parse_location(value)

    def test_refuses_non_strings(self):
        for value in (None, 7):
            with self.subTest(value=value):
                with self.assertRaisesRegex(
                    ValueError,
                    r"^the location must be an s3://<bucket>/<prefix> URI$",
                ):
                    copy_args.parse_location(value)


class OverlapTest(unittest.TestCase):
    def test_s3_overlap_true(self):
        for a, b in (
            ("s3://b/x", "s3://b/x"),
            ("s3://b/x", "s3://b/x/y"),
            ("s3://b/x/y", "s3://b/x"),
            ("s3://b/x/", "s3://b/x"),
        ):
            with self.subTest(a=a, b=b):
                self.assertTrue(copy_args.s3_overlap(a, b))

    def test_s3_overlap_false(self):
        for a, b in (
            ("s3://b/x", "s3://b/xy"),
            ("s3://b/x", "s3://b/y"),
        ):
            with self.subTest(a=a, b=b):
                self.assertFalse(copy_args.s3_overlap(a, b))

    def test_overlap_refusal(self):
        self.assertEqual(
            copy_args.overlap_refusal("s3://b/x", "s3://b/x/y"),
            "the target location must be a separate empty location, "
            "not the source, inside it or above it",
        )
        self.assertIsNone(copy_args.overlap_refusal("s3://b/x", "s3://b/y"))


class HelpersTest(unittest.TestCase):
    def test_quoted_target(self):
        self.assertEqual(
            copy_args.quoted_target(("warehouse", "gold", "events")),
            "`warehouse`.`gold`.`events`",
        )

    def test_row_count_refusal(self):
        self.assertIsNone(copy_args.row_count_refusal(3, 3))
        self.assertEqual(
            copy_args.row_count_refusal(3, 2),
            "row count mismatch: source=3 copied=2",
        )


class BaseDigestTwinTest(unittest.TestCase):
    def test_from_digest_matches_platform_spark_image(self):
        ours = Path(__file__).resolve().parents[1] / "Dockerfile"
        platform = (
            Path(__file__).resolve().parents[4] / "platform/images/spark/Dockerfile"
        )
        if not platform.exists():
            self.skipTest("platform/images/spark/Dockerfile is not checked out")

        def from_digest(path):
            for line in path.read_text().splitlines():
                if line.strip().startswith("FROM "):
                    match = re.search(r"@sha256:([0-9a-f]{64})", line)
                    if match:
                        return match.group(1)
                    self.fail(f"FROM line in {path} has no digest: {line}")
            self.fail(f"no FROM line in {path}")

        self.assertEqual(from_digest(ours), from_digest(platform))

    def test_delta_and_s3a_jars_are_shipped(self):
        dockerfile = (Path(__file__).resolve().parents[1] / "Dockerfile").read_text()
        self.assertIn("delta-spark_2.13-4.3.1.jar", dockerfile)
        self.assertIn("delta-storage-4.3.1.jar", dockerfile)
        self.assertIn("hadoop-aws-3.4.2.jar", dockerfile)


if __name__ == "__main__":
    unittest.main()
