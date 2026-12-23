"""Tests for the delta-snapshot protocol pre-check and base-digest twin."""

import re
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import precheck  # noqa: E402


def protocol_line(reader, writer):
    return '{"protocol":{"minReaderVersion":%s,"minWriterVersion":%s}}' % (reader, writer)


class ProtocolRefusalTest(unittest.TestCase):
    def test_protocol_1_2_is_allowed(self):
        self.assertIsNone(precheck.protocol_refusal([protocol_line(1, 2)]))

    def test_protocol_2_7_is_refused_with_the_library_sentence(self):
        self.assertEqual(
            precheck.protocol_refusal([protocol_line(2, 7)]),
            "InvalidProtocolVersionException: Delta protocol version (2,7) is too new "
            "for this version of Delta Standalone Reader/Writer (1,2)",
        )

    def test_protocol_3_7_is_refused_with_the_library_sentence(self):
        self.assertEqual(
            precheck.protocol_refusal([protocol_line(3, 7)]),
            "InvalidProtocolVersionException: Delta protocol version (3,7) is too new "
            "for this version of Delta Standalone Reader/Writer (1,2)",
        )

    def test_protocol_1_3_is_refused(self):
        self.assertEqual(
            precheck.protocol_refusal([protocol_line(1, 3)]),
            "InvalidProtocolVersionException: Delta protocol version (1,3) is too new "
            "for this version of Delta Standalone Reader/Writer (1,2)",
        )

    def test_log_without_protocol_action_raises(self):
        with self.assertRaisesRegex(ValueError, "the Delta log has no protocol action"):
            precheck.protocol_refusal(['{"metaData":{}}'])

    def test_malformed_json_line_raises(self):
        with self.assertRaisesRegex(ValueError, "Delta log line is not JSON"):
            precheck.protocol_refusal(["{not json"])

    def test_non_integer_reader_version_raises(self):
        with self.assertRaisesRegex(
            ValueError, "the Delta protocol version is not two integers"
        ):
            precheck.protocol_refusal(
                ['{"protocol":{"minReaderVersion":"two","minWriterVersion":2}}']
            )


class ParseTargetTest(unittest.TestCase):
    def test_accepts_catalog_namespace_table(self):
        self.assertEqual(
            precheck.parse_target("warehouse.gold.events"),
            ("warehouse", "gold", "events"),
        )

    def test_refuses_too_few_parts(self):
        with self.assertRaisesRegex(
            ValueError, "the target must be <catalog>.<namespace>.<table>"
        ):
            precheck.parse_target("gold.events")

    def test_refuses_empty_part(self):
        with self.assertRaisesRegex(
            ValueError, "the target must be <catalog>.<namespace>.<table>"
        ):
            precheck.parse_target("a..b")

    def test_refuses_too_many_parts(self):
        with self.assertRaisesRegex(
            ValueError, "the target must be <catalog>.<namespace>.<table>"
        ):
            precheck.parse_target("a.b.c.d")

    def test_namespace_and_table_drops_the_catalog(self):
        self.assertEqual(
            precheck.namespace_and_table(
                precheck.parse_target("warehouse.gold.events")
            ),
            ("gold", "events"),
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

    def test_s3a_jars_are_shipped(self):
        dockerfile = (Path(__file__).resolve().parents[1] / "Dockerfile").read_text()
        self.assertIn("hadoop-aws-3.4.2.jar", dockerfile)
        self.assertIn("bundle-2.29.52.jar", dockerfile)


if __name__ == "__main__":
    unittest.main()
