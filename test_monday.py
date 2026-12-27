from unittest import TestCase

from monday import parse_audition_query


class AuditionQueryTests(TestCase):
    def test_empty_items_preserve_candidate_columns(self):
        data = {"boards": [{"items_page": {"items": []}}]}
        for response in ({"data": data}, {"data": data, "errors": []}):
            with self.subTest(response=response):
                candidates = parse_audition_query(response)
                self.assertEqual(len(candidates), 0)
                self.assertEqual(list(candidates.columns), ["Name", "Group", "EMAIL", "RESULT"])

    def test_present_errors_must_be_an_empty_list(self):
        data = {"boards": [{"items_page": {"items": []}}]}
        for errors in ([{"message": "synthetic failure"}], {}, None, "", False, 0):
            with self.subTest(errors=errors), self.assertRaises(RuntimeError):
                parse_audition_query({"data": data, "errors": errors})

    def test_missing_or_malformed_items_are_not_empty_boards(self):
        for page in ({}, {"items": None}, {"items": {}}, {"items": ""}, {"items": [{}]}):
            with self.subTest(page=page), self.assertRaises((KeyError, TypeError)):
                parse_audition_query({"data": {"boards": [{"items_page": page}]}})
