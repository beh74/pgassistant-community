import json
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from flask import Flask

from apps.home import route_api, route_llm_tables
from apps.home import llm


class LlmStreamingTests(unittest.TestCase):
    def test_native_ollama_stream_yields_content_and_closes_response(self):
        response = MagicMock()
        response.status_code = 200
        response.iter_lines.return_value = iter([
            json.dumps({"message": {"thinking": "Checking the schema."}}).encode(),
            json.dumps({"message": {"content": "Hello"}}).encode(),
            json.dumps({"message": {"content": " world"}}).encode(),
            json.dumps({"done": True, "done_reason": "stop"}).encode(),
        ])
        settings = {
            "OPENAI_API_KEY": "",
            "LOCAL_LLM_URI": "http://ollama:11434/v1/",
            "OPENAI_API_MODEL": "qwen3:8b",
            "LLM_OLLAMA_PARAMETERS": {},
        }

        with (
            patch.object(llm, "get_config_value", side_effect=lambda key, default=None: settings.get(key, default)),
            patch.object(llm, "get_config_bool", return_value=True),
            patch.object(llm, "check_ollama_status", return_value="ollama"),
            patch.object(llm.requests, "post", return_value=response) as post,
        ):
            chunks = list(llm.iter_chatgpt_response([{"role": "user", "content": "Prompt"}]))

        self.assertEqual(chunks, [
            ("thinking", "Checking the schema."),
            ("content", "Hello"),
            ("content", " world"),
        ])
        payload = post.call_args.kwargs["json"]
        self.assertTrue(payload["stream"])
        self.assertEqual(payload["messages"][0]["role"], "system")
        self.assertEqual(payload["options"]["num_ctx"], 32768)
        response.close.assert_called_once()

    def test_openai_compatible_stream_yields_deltas(self):
        stream = MagicMock()
        stream.__iter__.return_value = iter([
            SimpleNamespace(choices=[SimpleNamespace(
                delta=SimpleNamespace(reasoning_content="Reviewing the schema."), finish_reason=None,
            )]),
            SimpleNamespace(choices=[SimpleNamespace(
                delta=SimpleNamespace(content="Hello"), finish_reason=None,
            )]),
            SimpleNamespace(choices=[SimpleNamespace(
                delta=SimpleNamespace(content=" world"), finish_reason="stop",
            )]),
        ])
        client = MagicMock()
        client.chat.completions.create.return_value = stream
        settings = {
            "OPENAI_API_KEY": "secret",
            "LOCAL_LLM_URI": "",
            "OPENAI_API_MODEL": "provider-model",
            "LLM_OPENAI_PARAMETERS": {"temperature": 0.4},
        }

        with (
            patch.object(llm, "get_config_value", side_effect=lambda key, default=None: settings.get(key, default)),
            patch.object(llm, "get_config_bool", return_value=True),
            patch.object(llm, "OpenAI", return_value=client),
        ):
            chunks = list(llm.iter_chatgpt_response([{"role": "user", "content": "Prompt"}]))

        self.assertEqual(chunks, [
            ("thinking", "Reviewing the schema."),
            ("content", "Hello"),
            ("content", " world"),
        ])
        call = client.chat.completions.create.call_args
        self.assertTrue(call.kwargs["stream"])
        self.assertEqual(call.kwargs["extra_body"], {"temperature": 0.4})
        stream.close.assert_called_once()

    def test_table_llm_post_renders_streaming_chat_shell(self):
        app = Flask(__name__, template_folder="apps/templates")
        app.secret_key = "test"
        app.register_blueprint(route_llm_tables.blueprint)
        client = app.test_client()
        with client.session_transaction() as session:
            session.update({
                "db_name": "example",
                "db_host": "localhost",
                "db_user": "tester",
                "db_port": 5432,
                "db_password": "secret",
            })

        with (
            patch.object(route_llm_tables.database, "get_resolved_database_name", return_value="example"),
            patch.object(route_llm_tables.ddl, "generate_tables_ddl", return_value="CREATE TABLE public.items (id int);"),
            patch.object(route_llm_tables.llm, "analyze_table_format", return_value="Review this table."),
            patch.object(route_llm_tables.graph_table, "generate_mermaid_table_dependencies_erdiagram", return_value=[]),
        ):
            response = client.post("/table_llm/public/items", data={"action": "chatgpt"})

        self.assertEqual(response.status_code, 200)
        self.assertIn(b"LLM", response.data)
        self.assertIn(b"Query", response.data)
        self.assertIn(b"Review this table.", response.data)
        self.assertIn(b"markdown-it.umd.min.js", response.data)

    def test_stream_endpoint_emits_sse_events_for_connected_session(self):
        app = Flask(__name__)
        app.secret_key = "test"
        app.register_blueprint(route_api.blueprint)
        client = app.test_client()
        with client.session_transaction() as session:
            session["db_name"] = "example"

        with patch.object(route_api.llm, "iter_chatgpt_response", return_value=iter([
            ("thinking", "Checking."), ("content", "Hello"), ("content", " world"),
        ])):
            response = client.post(
                "/api/v1/llm/stream",
                json={"messages": [{"role": "user", "content": "Prompt"}]},
                buffered=False,
            )
            body = b"".join(response.response)

        self.assertEqual(response.status_code, 200)
        self.assertIn(b"event: start", body)
        self.assertIn(b'event: thinking\ndata: {"text": "Checking."}', body)
        self.assertIn(b'event: delta\ndata: {"text": "Hello"}', body)
        self.assertIn(b"event: done", body)

    def test_local_markdown_it_bundle_is_present(self):
        project_root = Path(__file__).resolve().parents[1]
        bundle = project_root / "apps/static/assets/js/markdown-it.umd.min.js"
        license_file = project_root / "apps/static/assets/js/markdown-it.LICENSE"
        self.assertTrue(bundle.is_file())
        self.assertTrue(license_file.is_file())


if __name__ == "__main__":
    unittest.main()
