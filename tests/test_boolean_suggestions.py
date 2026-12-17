import unittest
from unittest.mock import MagicMock, patch

from apps.home import column_statistics, sqlhelper


class BooleanSuggestionsTests(unittest.TestCase):
    def suggestions(self, data_type, *results):
        conn = MagicMock()
        conn.cursor.return_value.__enter__.return_value.fetchall.side_effect = results
        with patch.object(sqlhelper.database, "connectdb", return_value=(conn, "OK")):
            return sqlhelper.fetch_column_data("items", "flag", data_type, {})

    def test_statistics_return_json_booleans(self):
        for data_type in ("boolean", "BOOL"):
            values = self.suggestions(data_type, [("{f,t}",)])
            self.assertIs(values[0], False)
            self.assertIs(values[1], True)

    def test_sample_preserves_false_and_null(self):
        values = self.suggestions("boolean", [(None,)], [(False,), ("f",), (True,), (None,)])
        self.assertEqual(values, [False, True, None])

    def test_text_suggestions_are_unchanged(self):
        self.assertEqual(self.suggestions("text", [("{t,f}",)]), ["t", "f"])

    def test_table_advisor_only_formats_boolean_columns(self):
        conn = MagicMock()
        conn.cursor.return_value.__enter__.return_value.fetchall.return_value = [
            (name, 0, 1, 2, "{f,t}", "{0.6,0.4}", None, None, 100, None, None, flag)
            for name, flag in (("active", True), ("label", False))
        ]
        stats = column_statistics.load_column_statistics(conn, "public", "items")
        values = [[item["value"] for item in col["most_common_values"]] for col in stats["columns"]]
        self.assertEqual(values, [["FALSE", "TRUE"], ["f", "t"]])
