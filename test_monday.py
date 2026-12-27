from datetime import date
from unittest import TestCase

from monday import _parse_roster_query, parse_audition_query


class AuditionQueryTests(TestCase):
    def test_empty_items_preserve_candidate_columns(self):
        data = {"boards": [{"items_page": {"items": []}}]}
        for response in ({"data": data}, {"data": data, "errors": []}):
            with self.subTest(response=response):
                candidates = parse_audition_query(response)
                self.assertEqual(len(candidates), 0)
                self.assertEqual(list(candidates.columns), ["Name", "Group", "EMAIL", "RESULT"])

    def test_failed_or_malformed_queries_are_not_empty_boards(self):
        data = {"boards": [{"items_page": {"items": []}}]}
        for errors in ([{"message": "synthetic failure"}], {}, None, "", False, 0):
            with self.subTest(errors=errors), self.assertRaises(Exception):
                parse_audition_query({"data": data, "errors": errors})

    def test_query_must_return_one_board(self):
        empty = {"items_page": {"items": []}}
        for data in ({}, {"boards": None}, {"boards": []}, {"boards": [empty, empty]}):
            with self.subTest(data=data), self.assertRaises(Exception):
                parse_audition_query({"data": data})

    def test_missing_or_malformed_items_are_not_empty_boards(self):
        for page in ({}, {"items": None}, {"items": {}}, {"items": ""}, {"items": [{}]}):
            with self.subTest(page=page), self.assertRaises(Exception):
                parse_audition_query({"data": {"boards": [{"items_page": page}]}})


class RosterQueryTests(TestCase):
    def setUp(self):
        voice = {
            "title": "Voice Part",
            "settings_str": '{"labels": {}, "labels_positions_v2": {}, "labels_colors": {}}',
        }
        self.concert = {"title": "Oct 30-31, 2026"}
        self.email = {"column": {"title": "Email"}, "text": "singer@example.com"}
        self.values = [{"column": voice, "text": "Bass"}, self.email]
        singer = {"name": "Example Singer", "column_values": self.values}
        board = {"columns": [voice, self.concert], "items_page": {"items": [singer]}}
        self.response = {"data": {"boards": [board]}}

    def test_concert_declared_on_board_but_missing_from_all_items(self):
        with self.assertRaises(Exception):
            _parse_roster_query(self.response)

    def test_missing_email_is_rejected(self):
        self.values.remove(self.email)
        self.values.append({"column": self.concert, "text": "Yes"})
        with self.assertRaises(Exception):
            _parse_roster_query(self.response)

    def test_non_string_email_is_rejected(self):
        self.values.append({"column": self.concert, "text": "Yes"})
        for invalid in (False, 0, [], {}):
            with self.subTest(invalid=invalid):
                self.email["text"] = invalid
                with self.assertRaisesRegex(RuntimeError, "invalid Email text"):
                    _parse_roster_query(self.response)

    def test_explicit_blank_emails_are_valid(self):
        self.values.append({"column": self.concert, "text": "Yes"})
        for blank in ("", None):
            with self.subTest(blank=blank):
                self.email["text"] = blank
                roster = _parse_roster_query(self.response)
                if blank is None:
                    self.assertTrue(roster["Email"].isna().all())
                else:
                    self.assertEqual(roster["Email"].iloc[0], "")

    def test_invalid_concert_status_types_are_rejected(self):
        self.values.append({"column": self.concert, "text": "Yes"})
        for invalid in (False, 0, [], {}):
            with self.subTest(invalid=invalid):
                self.values[-1]["text"] = invalid
                with self.assertRaises(Exception):
                    _parse_roster_query(self.response)

    def test_unrecognized_concert_statuses_are_rejected(self):
        self.values.append({"column": self.concert, "text": ""})
        for invalid in ("Yes ", "yes", " ", "Unknown"):
            with self.subTest(invalid=invalid):
                self.values[-1]["text"] = invalid
                with self.assertRaises(Exception):
                    _parse_roster_query(self.response)

    def test_supported_concert_statuses_are_preserved(self):
        self.values.append({"column": self.concert, "text": ""})
        for status in ("Yes", "Partial", "Maybe", "No"):
            with self.subTest(status=status):
                self.values[-1]["text"] = status
                roster = _parse_roster_query(self.response)
                self.assertEqual(roster[date(2026, 10, 31)].tolist(), [status])

    def test_explicit_blank_concert_statuses_are_valid(self):
        self.values.append({"column": self.concert, "text": ""})
        for blank in ("", None):
            with self.subTest(blank=blank):
                self.values[-1]["text"] = blank
                roster = _parse_roster_query(self.response)
                self.assertEqual(len(roster), 1)
                status = roster[date(2026, 10, 31)]
                if blank is None:
                    self.assertTrue(status.isna().all())
                else:
                    self.assertEqual(status.iloc[0], "")
