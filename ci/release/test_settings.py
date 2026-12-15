import copy
import unittest

from check_settings import REQUIRED_QUEUE_RULES, audit


class SettingsTests(unittest.TestCase):
    def test_python_style_queue_configuration_passes(self):
        self.assertEqual(audit(REQUIRED_QUEUE_RULES), [])

    def test_missing_queue_and_gate_fail(self):
        self.assertEqual(len(audit([])), 2)

    def test_multiple_entries_wrong_app_and_short_timeout_fail(self):
        for rule_index, key, value in [
            (0, "max_entries_to_build", 2),
            (0, "max_entries_to_merge", 2),
            (0, "merge_method", "SQUASH"),
            (0, "check_response_timeout_minutes", 180),
        ]:
            rules = copy.deepcopy(REQUIRED_QUEUE_RULES)
            rules[rule_index]["parameters"][key] = value
            self.assertTrue(audit(rules))
        rules = copy.deepcopy(REQUIRED_QUEUE_RULES)
        rules[1]["parameters"]["required_status_checks"][0]["integration_id"] = None
        self.assertTrue(audit(rules))


if __name__ == "__main__":
    unittest.main()
