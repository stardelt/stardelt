"""Tests of scripts/guard_crds.py (#1628 slice S5).

Run from nova/: python3 -m unittest discover -s scripts -p 'test_*.py'
"""

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import guard_crds  # noqa: E402


class GuardCrdsTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.root = Path(self.dir.name)

    def tearDown(self):
        self.dir.cleanup()

    def write(self, name, text):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        return path

    def test_a_clean_file_passes(self):
        self.write("clean.rs", 'fn main() { let _ = "hello"; }\n')
        self.assertEqual(guard_crds.scan(self.root), [])
        self.assertEqual(guard_crds.main(["--root", str(self.root)]), 0)

    def test_a_group_version_kind_call_fails_with_its_path_and_line(self):
        self.write("bad.rs", "fn main() {\n    let _ = GroupVersionKind::gvk();\n}\n")
        sites = guard_crds.scan(self.root)
        self.assertEqual(len(sites), 1)
        self.assertTrue(sites[0].startswith("bad.rs:2: hand-written CRD site:"), sites)

    def test_a_bare_api_version_literal_fails(self):
        self.write(
            "bad.rs",
            'fn main() {\n    let _ = json!({"apiVersion": "stardelt.io/v1alpha1"});\n}\n',
        )
        sites = guard_crds.scan(self.root)
        self.assertEqual(len(sites), 1)
        self.assertTrue(sites[0].startswith("bad.rs:2: hand-written CRD site:"), sites)
        self.assertEqual(guard_crds.main(["--root", str(self.root)]), 1)

    def test_the_literal_inside_cfg_test_passes(self):
        self.write(
            "ok.rs",
            '#[cfg(test)]\nmod tests {\n    fn doc() {\n'
            '        let _ = json!({"apiVersion": "stardelt.io/v1alpha1"});\n'
            "    }\n}\n",
        )
        self.assertEqual(guard_crds.scan(self.root), [])

    def test_a_tests_rs_file_passes(self):
        self.write(
            "tests.rs",
            'fn doc() { let _ = json!({"apiVersion": "stardelt.io/v1alpha1"}); }\n',
        )
        self.assertEqual(guard_crds.scan(self.root), [])

    def test_whitespace_variants_fail(self):
        self.write(
            "bad.rs",
            'fn main() {\n'
            '    let a = json!({"apiVersion":   "stardelt.io/v1alpha1"});\n'
            '    let b = json!({"apiVersion"\n        : "stardelt.io/v1alpha1"});\n'
            "    let c = GroupVersionKind :: gvk();\n"
            "}\n",
        )
        sites = guard_crds.scan(self.root)
        self.assertEqual(
            [site.split(":")[1] for site in sites], ["2", "3", "5"], sites
        )

    def test_whitespace_inside_the_literal_words_passes(self):
        self.write(
            "clean.rs",
            'fn main() { let _ = "apiVersion is not a document"; }\n',
        )
        self.assertEqual(guard_crds.scan(self.root), [])

    def test_a_cfg_test_in_a_comment_does_not_hide_the_next_item(self):
        self.write(
            "bad.rs",
            "// #[cfg(test)]\n"
            'fn bad() { let _ = json!({"apiVersion": "stardelt.io/v1alpha1"}); }\n',
        )
        sites = guard_crds.scan(self.root)
        self.assertEqual(len(sites), 1, sites)
        self.assertTrue(sites[0].startswith("bad.rs:2:"), sites)

    def test_a_cfg_test_in_a_string_does_not_hide_the_next_item(self):
        self.write(
            "bad.rs",
            'const S: &str = "#[cfg(test)]";\n'
            'fn bad() { let _ = json!({"apiVersion": "stardelt.io/v1alpha1"}); }\n',
        )
        sites = guard_crds.scan(self.root)
        self.assertEqual(len(sites), 1, sites)
        self.assertTrue(sites[0].startswith("bad.rs:2:"), sites)

    def test_an_escaped_json_string_literal_fails(self):
        self.write(
            "bad.rs",
            'fn main() {\n'
            '    let _ = serde_json::from_str("{\\"apiVersion\\": \\"stardelt.io/v1alpha1\\"}");\n'
            "}\n",
        )
        sites = guard_crds.scan(self.root)
        self.assertEqual(len(sites), 1, sites)
        self.assertTrue(sites[0].startswith("bad.rs:2:"), sites)

    def test_a_cfg_test_on_a_struct_field_does_not_hide_the_next_item(self):
        self.write(
            "bad.rs",
            "struct S {\n"
            "    #[cfg(test)]\n"
            "    only_test: bool,\n"
            "}\n"
            'fn bad() { let _ = json!({"apiVersion": "stardelt.io/v1alpha1"}); }\n',
        )
        sites = guard_crds.scan(self.root)
        self.assertEqual(len(sites), 1, sites)
        self.assertTrue(sites[0].startswith("bad.rs:5:"), sites)

    def test_an_escaped_quote_char_before_a_site_does_not_desync_the_scanner(self):
        self.write(
            "bad.rs",
            "const Q: char = '\\'';\n"
            'fn bad() { let _ = json!({"apiVersion": "stardelt.io/v1alpha1"}); }\n',
        )
        sites = guard_crds.scan(self.root)
        self.assertEqual(len(sites), 1, sites)
        self.assertTrue(sites[0].startswith("bad.rs:2:"), sites)

        (self.root / "bad.rs").write_text(
            "const Q: char = '\\'';\n"
            "#[cfg(test)]\n"
            "mod tests {\n"
            '    fn doc() { let _ = json!({"apiVersion": "stardelt.io/v1alpha1"}); }\n'
            "}\n",
            encoding="utf-8",
        )
        self.assertEqual(guard_crds.scan(self.root), [])

    def test_a_literal_in_a_comment_or_string_does_not_fail(self):
        self.write(
            "clean.rs",
            '// {"apiVersion": "stardelt.io/v1alpha1"}\n'
            'const A: &str = "GroupVersionKind::gvk";\n'
            "fn main() {}\n",
        )
        self.assertEqual(guard_crds.scan(self.root), [])

    def test_a_brace_in_a_string_inside_cfg_test_does_not_break_masking(self):
        self.write(
            "ok.rs",
            '#[cfg(test)]\nmod tests {\n'
            '    const S: &str = "}";\n'
            '    fn doc() { let _ = json!({"apiVersion": "stardelt.io/v1alpha1"}); }\n'
            "}\n"
            'fn bad() { let _ = json!({"apiVersion": "stardelt.io/v1alpha1"}); }\n',
        )
        sites = guard_crds.scan(self.root)
        self.assertEqual(len(sites), 1, sites)
        self.assertTrue(sites[0].startswith("ok.rs:6:"), sites)


if __name__ == "__main__":
    unittest.main()
