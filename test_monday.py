from unittest import TestCase

from monday import parse_audition_query


class AuditionQueryTests(TestCase):
    def test_empty_items_preserve_candidate_columns(self):
        candidates = parse_audition_query({"data": {"boards": [{"items_page": {"items": []}}]}})

        self.assertEqual(len(candidates), 0)
        self.assertEqual(list(candidates.columns), ["Name", "Group", "EMAIL", "RESULT"])

    def test_graphql_errors_invalidate_an_empty_board(self):
        response = {
            "data": {"boards": [{"items_page": {"items": []}}]},
            "errors": [{"message": "synthetic failure"}],
        }
        with self.assertRaises(RuntimeError):
            parse_audition_query(response)

    def test_missing_or_malformed_items_are_not_empty_boards(self):
        for page in ({}, {"items": None}, {"items": {}}, {"items": ""}, {"items": [{}]}):
            with self.subTest(page=page), self.assertRaises((KeyError, TypeError)):
                parse_audition_query({"data": {"boards": [{"items_page": page}]}})
