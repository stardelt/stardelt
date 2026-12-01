"""The role row's verdict table (stardelt#2604): no dataset is UNVERIFIED, no grant is a FAIL."""

import unittest

from scripts.superset_role_state import state


class SupersetRoleState(unittest.TestCase):
    def test_no_output_is_missing(self):
        self.assertEqual(state("", "", "")[0], "missing")

    def test_a_fresh_install_without_a_dataset_is_unverified(self):
        self.assertEqual(state("96", "0", "0")[0], "unverified")

    def test_datasets_without_the_grant_still_fail(self):
        self.assertEqual(state("93", "0", "3")[0], "fail")

    def test_an_unreadable_dataset_count_keeps_the_old_rule(self):
        self.assertEqual(state("93", "0", "-1")[0], "fail")

    def test_a_converged_role_is_ok(self):
        self.assertEqual(state("96", "3", "3")[0], "ok")


if __name__ == "__main__":
    unittest.main()
