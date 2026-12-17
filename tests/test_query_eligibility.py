import unittest
from unittest.mock import patch

from flask import Flask, session

from apps.home import ranking, route_analyze, sqlhelper


class QueryEligibilityTests(unittest.TestCase):
    def test_supported_statements(self):
        for sql in ("SELECT 'EXPLAIN ANALYZE'", "WITH x AS (SELECT $1) SELECT * FROM x",
                    "UPDATE t SET a = $1", "INSERT INTO t VALUES ($1)",
                    "DELETE FROM t", "SELECT DATE $1"):
            with self.subTest(sql=sql):
                self.assertTrue(sqlhelper.can_analyze_query(sql))

    def test_unsupported_statements(self):
        for sql in (None, "", "SELECT * FROM", "SELECT 1; SELECT 2", "ANALYZE t",
                    "EXPLAIN SELECT 1", "/* app */ explain analyze SELECT 1",
                    "-- plan\nExPlAiN (GENERIC_PLAN TRUE) SELECT $1"):
            with self.subTest(sql=sql):
                self.assertFalse(sqlhelper.can_analyze_query(sql))

    def test_ranking_skips_commented_explain(self):
        rows = [{"query": sql} for sql in (
            "/* app */ -- plan\nEXPLAIN (ANALYZE) SELECT 1", "-- ok\nSELECT 1"
        )]
        self.assertEqual([r["query"] for r in ranking.rank_queries(rows)], ["-- ok\nSELECT 1"])

    def test_direct_requests_never_execute_a_nested_plan(self):
        app = Flask(__name__)
        app.secret_key = "test"
        db = route_analyze.database
        sql = "/* app */ EXPLAIN (GENERIC_PLAN TRUE, FORMAT JSON) SELECT $1"
        with (
            patch.object(db, "get_pgstat_query_by_id", return_value=sql),
            patch.object(db, "generic_select_with_sql") as execute,
        ):
            for method, action in (("GET", ""), ("POST", "analyze"), ("POST", "generic_plan")):
                with app.test_request_context("/analyze/42", method=method, data={"action": action}):
                    session.update(db_name="test", version="16")
                    self.assertEqual(route_analyze.analyze_query("42")[1], 400)
            execute.assert_not_called()
