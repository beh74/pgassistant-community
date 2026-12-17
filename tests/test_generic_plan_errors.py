import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import psycopg2
from flask import Flask, session

from apps.home import route_analyze as route


class PlanFailure(psycopg2.Error):
    pgcode = "42725"
    diag = SimpleNamespace(message_primary="function unnest(unknown) is not unique <test>")


class GenericPlanErrors(unittest.TestCase):
    def render_failure(self, failure):
        app = Flask("apps")
        app.secret_key = "test"
        data = {"action": "generic_plan", "$1": "saved-value"}
        with (
            app.test_request_context("/analyze/42", method="POST", data=data),
            patch.object(route.database, "get_pgstat_query_by_id", return_value="SELECT unnest($1)"),
            patch.object(route.sqlhelper, "get_genius_parameters", return_value={}),
            patch.object(route.database, "generic_select_with_sql", side_effect=failure) as execute,
        ):
            session.update(db_name="test", version="16")
            result = route.analyze_query("42")
            execute.assert_called_once()
            self.assertIn("EXPLAIN (GENERIC_PLAN TRUE", execute.call_args.args[1])
            self.assertIsInstance(result, str)
            return result

    def test_server_rejection_keeps_form_and_escapes_primary_message(self):
        html = self.render_failure(PlanFailure("private traceback context"))
        self.assertIn("PostgreSQL could not generate a generic plan", html)
        self.assertIn("SQLSTATE 42725", html)
        self.assertIn("unnest(unknown) is not unique &lt;test&gt;", html)
        self.assertIn("unnest($1::uuid[])", html)
        self.assertNotIn("private traceback context", html)
        self.assertIn('value="saved-value"', html)
        self.assertIn('id="generic_plan"', html)

    def test_no_server_diagnostic(self):
        for failure in (psycopg2.OperationalError("private connection details"), lambda *_: []):
            html = self.render_failure(failure)
            self.assertIn("Generic plan unavailable", html)
            self.assertNotIn("private connection details", html)
            self.assertNotIn("PostgreSQL could not generate", html)

    def test_other_codes(self):
        for code in ("42804", "42P18", "42501", "ZZ999"):
            error = SimpleNamespace(pgcode=code, diag=SimpleNamespace(message_primary="server message"))
            info = route._generic_plan_error(error)
            self.assertEqual(info["type_issue"], code in ("42804", "42P18"))
            self.assertEqual(info["message"], "server message")
            self.assertEqual(info["code"], code)

    def test_failed_statement_closes_connection(self):
        connection = Mock()
        with (
            patch.object(route.database, "connectdb", return_value=(connection, "OK")),
            patch.object(route.database, "db_fetch_json", side_effect=PlanFailure()),
            self.assertRaises(PlanFailure),
        ):
            route.database.generic_select_with_sql({}, "EXPLAIN (GENERIC_PLAN) SELECT unnest($1)")
        connection.close.assert_called_once()
