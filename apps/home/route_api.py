# -*- encoding: utf-8 -*-
"""
API routes.

"""
import json
import time

import requests
from flask import Response, jsonify, request, session, stream_with_context

from apps.home import blueprint
from . import api_helper
from . import config
from . import database
from . import executive_plan
from . import reporting
from . import sqlhelper
from . import indexe_helper
from . import query_index_advisor
from . import query_parameter_advisor
from . import query_table_stats
from . import query_column_usage
from . import schema_helper
from . import fillfactor_advisor
from . import column_statistics
from . import table_statistics
from . import collector_history
from . import query_history
from . import llm
from . import pgtune
from . import pgtune_resource_detector
from . import pgtune_hugepages


_EXECUTIVE_HISTORY_PLAN_CACHE = {}
_EXECUTIVE_HISTORY_PLAN_CACHE_SECONDS = 300


@blueprint.route("/api/v1/llm/stream", methods=["POST"])
def api_llm_stream():
    """Stream one LLM conversation turn as server-sent events."""
    has_database = bool(session.get("db_name") or session.get("db_uri"))
    has_collector_target = bool(
        collector_history.is_configured() and str(session.get("target_id") or "").strip()
    )
    if not has_database and not has_collector_target:
        return jsonify({"success": False, "error": "Connect a database or select a Collector target."}), 401

    payload = request.get_json(silent=True) or {}
    messages = payload.get("messages")
    if not isinstance(messages, list) or not messages:
        return jsonify({"success": False, "error": "A non-empty messages array is required."}), 400
    if len(messages) > 80:
        return jsonify({"success": False, "error": "The conversation is too long."}), 400

    normalized_messages = []
    total_chars = 0
    for message in messages:
        if not isinstance(message, dict) or message.get("role") not in ("user", "assistant"):
            return jsonify({"success": False, "error": "Messages must have a user or assistant role."}), 400
        content = message.get("content")
        if not isinstance(content, str):
            return jsonify({"success": False, "error": "Message content must be text."}), 400
        if not content.strip():
            return jsonify({"success": False, "error": "Message content cannot be empty."}), 400
        total_chars += len(content)
        if total_chars > 1_000_000:
            return jsonify({"success": False, "error": "The conversation exceeds the size limit."}), 413
        normalized_messages.append({"role": message["role"], "content": content})
    if normalized_messages[0]["role"] != "user":
        return jsonify({"success": False, "error": "The first conversation message must be from the user."}), 400
    if normalized_messages[-1]["role"] != "user":
        return jsonify({"success": False, "error": "The last conversation message must be from the user."}), 400

    def event_stream():
        response_stream = llm.iter_chatgpt_response(normalized_messages)
        try:
            yield "event: start\ndata: {}\n\n"
            for chunk_kind, text_chunk in response_stream:
                event_data = json.dumps({"text": text_chunk}, ensure_ascii=False)
                event_name = "thinking" if chunk_kind == "thinking" else "delta"
                yield f"event: {event_name}\ndata: {event_data}\n\n"
            yield "event: done\ndata: {}\n\n"
        except GeneratorExit:
            raise
        except Exception as exc:
            event_data = json.dumps({"error": str(exc)}, ensure_ascii=False)
            yield f"event: error\ndata: {event_data}\n\n"
        finally:
            close_stream = getattr(response_stream, "close", None)
            if callable(close_stream):
                close_stream()

    response = Response(
        stream_with_context(event_stream()),
        mimetype="text/event-stream",
    )
    response.headers["Cache-Control"] = "no-cache, no-transform"
    response.headers["X-Accel-Buffering"] = "no"
    return response


def _history_current_plan(db_config, *, refresh=False):
    identity = collector_history.database_identity(db_config)
    key = tuple(identity.get(field) for field in ("db_host", "db_port", "db_name", "db_user"))
    cached = _EXECUTIVE_HISTORY_PLAN_CACHE.get(key)
    if not refresh and cached and time.monotonic() - cached[0] < _EXECUTIVE_HISTORY_PLAN_CACHE_SECONDS:
        return cached[1]
    plan = executive_plan.build_executive_plan(db_config)
    if len(_EXECUTIVE_HISTORY_PLAN_CACHE) >= 32:
        oldest_key = min(_EXECUTIVE_HISTORY_PLAN_CACHE, key=lambda item: _EXECUTIVE_HISTORY_PLAN_CACHE[item][0])
        _EXECUTIVE_HISTORY_PLAN_CACHE.pop(oldest_key, None)
    _EXECUTIVE_HISTORY_PLAN_CACHE[key] = (time.monotonic(), plan)
    return plan


@blueprint.route("/execute", methods=["POST"])
def execute_sql():
    con = None
    try:
        sql = request.json.get("sql")
        if not sql:
            return jsonify({"error": "No SQL clause provided", "success": False})

        con, _ = database.connectdb(session)
        result = database.db_exec_recommandation(con, sql)

        return jsonify(result)
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500
    finally:
        if con is not None:
            con.close()


@blueprint.route("/api/v1/pgtune/huge-pages", methods=["GET"])
def api_pgtune_huge_pages():
    """Inspect current settings only; never change the database or its host."""
    if not session.get("db_name") and not session.get("db_uri"):
        return jsonify({"error": "Database is not connected."}), 401
    connection = None
    try:
        connection, _ = database.connectdb(session)
        if connection is None:
            return jsonify({"error": "Unable to connect to database."}), 500
        return jsonify(pgtune_hugepages.inspect_huge_pages(connection))
    except Exception:
        return jsonify({"error": "Unable to read Huge Pages settings from PostgreSQL."}), 500
    finally:
        if connection is not None:
            connection.close()


@blueprint.route("/api/v1/pgtune/resources", methods=["GET"])
def api_pgtune_resources():
    """Detect resources visible to the connected PostgreSQL server."""
    if not session.get("db_name") and not session.get("db_uri"):
        return jsonify({"success": False, "error": "Database is not connected."}), 401

    connection = None
    try:
        connection, message = database.connectdb(session)
        if connection is None:
            return jsonify({"success": False, "error": message or "Unable to connect to database."}), 500
        result = pgtune_resource_detector.detect_postgresql_resources(connection)
        return jsonify(result)
    except RuntimeError as exc:
        return jsonify({
            "success": False,
            "error": str(exc),
            "hint": (
                "The connected database role must be allowed to use pg_read_file "
                "on Linux system files (typically through superuser or "
                "pg_read_server_files privileges)."
            ),
        }), 422
    except Exception as exc:
        return jsonify({"success": False, "error": str(exc)}), 500
    finally:
        if connection is not None:
            connection.close()


@blueprint.route('/api/v1/fetch_column_data', methods=['POST'])
def fetch_column_data_route():
    """
    Flask route to fetch data from a column in a table.
    Expects a JSON payload with 'table', 'column', and 'data_type'.
    """
    try:
        payload = request.json
        table = payload.get('table')
        column = payload.get('column')
        data_type = payload.get('data_type')

        if not table or not column or not data_type:
            return jsonify({"error": "Missing required parameters (table, column, data_type)."}), 400

        result = sqlhelper.fetch_column_data(table, column, data_type, session)

        return jsonify({"data": result})

    except Exception as e:
        return jsonify({"error": str(e)}), 500


@blueprint.route("/api/v1/llm_get_models", methods=["POST"])
def llm_get_models():
    data = request.get_json(silent=True) or {}
    llm_uri = data.get("llm_uri", "").rstrip("/")
    api_key = data.get("llm_api_key", "").strip()
    verify_ssl = data.get("llm_verify_ssl", True) is not False

    configured_uri = str(config.get_config_value("LOCAL_LLM_URI", "") or "").rstrip("/")
    if not api_key and not data.get("clear_saved_api_key") and llm_uri == configured_uri:
        api_key = str(config.get_config_value("OPENAI_API_KEY", "") or "").strip()

    if not llm_uri:
        return jsonify({"error": "Missing LLM URI"}), 400

    models_url = f"{llm_uri}/models"
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"

    try:
        response = requests.get(
            models_url,
            headers=headers,
            timeout=10,
            verify=verify_ssl,
        )
        response.raise_for_status()
        models_data = response.json()
        model_names = _extract_openai_model_ids(models_data)

        return jsonify({"models": model_names})

    except requests.Timeout:
        return jsonify({"error": "The LLM endpoint did not respond within 10 seconds."}), 504
    except requests.HTTPError as exc:
        upstream = exc.response
        detail = _extract_upstream_error(upstream)
        status = upstream.status_code if upstream is not None else 502
        return jsonify({"error": f"LLM endpoint returned HTTP {status}: {detail}"}), status
    except requests.RequestException as exc:
        return jsonify({"error": f"Unable to reach the LLM endpoint: {exc}"}), 502
    except (ValueError, TypeError) as exc:
        return jsonify({"error": f"Invalid model-list response: {exc}"}), 502


def _extract_openai_model_ids(payload):
    """Read OpenAI-compatible model IDs from list or single-object data."""
    if not isinstance(payload, dict):
        raise TypeError("the response body is not a JSON object")
    models = payload.get("data")
    if isinstance(models, dict):
        models = [models]
    if not isinstance(models, list):
        raise TypeError("the 'data' field is not a list")
    return [
        str(model["id"])
        for model in models
        if isinstance(model, dict) and model.get("id")
    ]


def _extract_upstream_error(response):
    """Return a useful upstream error without echoing request credentials."""
    if response is None:
        return "request failed"
    try:
        payload = response.json()
    except ValueError:
        text = (response.text or "").strip()
        return text[:300] if text else "no error detail was returned"

    error = payload.get("error") if isinstance(payload, dict) else None
    if isinstance(error, dict):
        return str(
            error.get("message")
            or error.get("description")
            or error.get("code")
            or "request rejected"
        )
    if isinstance(error, str):
        return error
    if isinstance(payload, dict) and payload.get("message"):
        return str(payload["message"])
    return "request rejected"


@blueprint.route("/api/v1/report", methods=["POST"])
def api_database_report():
    try:
        data = request.get_json(force=True)

        if not data or "db_config" not in data:
            return jsonify({"error": "Missing 'db_config' in request body"}), 400
        db_config = data["db_config"]

        required_keys = ["db_host", "db_port", "db_name", "db_user", "db_password"]
        missing = [k for k in required_keys if k not in db_config]
        if missing:
            return jsonify({"error": f"Missing keys in db_config: {', '.join(missing)}"}), 400

        database_reports = reporting.get_database_report(
            db_config,
            report_yaml_definition_file="./reporting.yml",
            template_folder="db_report_templates"
        )
        if not database_reports:
            return jsonify({"error": "No report generated"}), 500
        return Response(database_reports, mimetype="text/markdown; charset=utf-8")

    except Exception as e:
        return jsonify({"error": str(e)}), 500


@blueprint.route("/api/v1/rank_top_50_queries", methods=["GET"])
@blueprint.route("/api/v1/rank_top_10_queries", methods=["GET"])
def api_rank_top_50_queries():
    """Return up to 50 ranked queries.

    The top-10 route is kept as a compatibility alias for deployed Collectors.
    """
    try:
        data = request.get_json(force=True)

        if not data or "db_config" not in data:
            return jsonify({"error": "Missing 'db_config' in request body"}), 400
        db_config = data["db_config"]
        result = api_helper.get_rank_top_50_queries_status(db_config)
        return jsonify(result)
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@blueprint.route("/api/v1/query_index_advisor", methods=["GET", "POST"])
def api_query_index_advisor():
    try:
        data = request.get_json(silent=True) or {}
        db_config = data.get("db_config") or session

        if not db_config or not (db_config.get("db_name") or db_config.get("db_uri")):
            return jsonify({"success": False, "error": "Database is not connected."}), 401

        limit = data.get("limit", 10)
        try:
            limit = max(1, min(int(limit), 50))
        except (TypeError, ValueError):
            limit = 10

        result = query_index_advisor.analyze_top_ranked_query_indexes(
            db_config,
            limit=limit,
        )
        return jsonify(result)
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500


@blueprint.route("/api/v1/query_parameter_advisor", methods=["GET", "POST"])
def api_query_parameter_advisor():
    data = request.get_json(silent=True)
    if data is None:
        data = {}
    if not isinstance(data, dict):
        return jsonify({"success": False, "error": "The request body must be a JSON object."}), 400
    try:
        data_size_class = pgtune.validate_data_size_class(
            data.get("data_size_class", request.args.get("data_size_class"))
        )
    except ValueError as exc:
        return jsonify({"success": False, "error": str(exc)}), 400
    try:
        db_config = data.get("db_config") or session

        if not db_config or not (db_config.get("db_name") or db_config.get("db_uri")):
            return jsonify({"success": False, "error": "Database is not connected."}), 401

        result = query_parameter_advisor.analyze_query_parameter_workload(
            db_config, data_size_class=data_size_class,
        )
        return jsonify(result)
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500


@blueprint.route("/api/v1/executive_plan", methods=["GET", "POST"])
def api_executive_plan():
    """Build and return the complete Executive Plan as JSON."""
    try:
        data = request.get_json(silent=True) or {}
        db_config = data.get("db_config") or session

        if not db_config or not (db_config.get("db_name") or db_config.get("db_uri")):
            return jsonify({"success": False, "error": "Database is not connected."}), 401

        return jsonify(executive_plan.build_executive_plan(db_config))
    except Exception as exc:
        return jsonify({"success": False, "error": str(exc)}), 500


@blueprint.route("/api/v1/collector/targets", methods=["GET", "POST"])
def api_collector_targets():
    if not collector_history.is_configured():
        return jsonify({"success": False, "error": "Collector is not configured."}), 404

    try:
        query = (request.args.get("q") or "").strip()
        try:
            limit = int(request.args.get("limit") or 50)
        except ValueError:
            return jsonify({"success": False, "error": "Target limit must be an integer."}), 400
        db_config = session
        if request.method == "POST":
            payload = request.get_json(silent=True)
            if not isinstance(payload, dict):
                return jsonify({"error": "Connection parameters are required."}), 400
            db_config = {
                key: str(payload.get(key) or "").strip()
                for key in ("db_uri", "db_host", "db_port", "db_name", "db_user", "db_password")
            }
            # Preserve password whitespace and never merge an old session identity.
            db_config["db_password"] = str(payload.get("db_password") or "")
            if not db_config["db_uri"] and not all(
                db_config[key] for key in ("db_host", "db_port", "db_name", "db_user")
            ):
                return jsonify({"error": "Enter a connection URI or complete the connection fields first."}), 400
            connection, message = database.connectdb(db_config)
            if connection is None:
                return jsonify({"error": "Database connection failed. Check the connection fields and URI options."}), 400
            connection.close()
        result = collector_history.list_targets(db_config, query=query, limit=limit)
        available_ids = {target["target_id"] for target in result["targets"]}
        selected_target_id = session.get("target_id") if request.method == "GET" else None
        if selected_target_id not in available_ids:
            selected_target_id = None
        result["selected_target_id"] = selected_target_id
        return jsonify(result)
    except collector_history.CollectorHistoryError as exc:
        return jsonify({"success": False, "error": str(exc)}), 503


@blueprint.route("/api/v1/collector/target", methods=["POST"])
def api_collector_target():
    if not collector_history.is_configured():
        return jsonify({"success": False, "error": "Collector is not configured."}), 404
    target_id = str((request.get_json(silent=True) or {}).get("target_id") or "").strip()
    try:
        if target_id and not collector_history.target_exists(target_id):
            return jsonify({"success": False, "error": "Unknown Collector target."}), 404
        if target_id:
            session["target_id"] = target_id
        else:
            session.pop("target_id", None)
        session.modified = True
        return jsonify({"success": True, "target_id": target_id or None})
    except collector_history.CollectorHistoryError as exc:
        return jsonify({"success": False, "error": str(exc)}), 503


@blueprint.route("/api/v1/executive_plan/history", methods=["GET"])
def api_executive_plan_history():
    if not collector_history.is_configured():
        return jsonify({"success": False, "error": "Executive Plan history is not configured."}), 404
    if not session.get("db_name") and not session.get("db_uri"):
        return jsonify({"success": False, "error": "Database is not connected."}), 401

    target_id = str(session.get("target_id") or "").strip()
    if not target_id:
        return jsonify({
            "success": False,
            "error": "Select a Collector target in Database connection settings first.",
        }), 400
    period = (request.args.get("period") or "30").strip().lower()
    team = (request.args.get("team") or "ALL").strip()
    try:
        days = (
            None if period in {"all", "infinite", "infinit"}
            else "latest" if period == "latest"
            else int(period)
        )
        if not collector_history.target_exists(target_id):
            return jsonify({"success": False, "error": "Unknown collector target."}), 404
        current_plan = _history_current_plan(
            session,
            refresh=request.args.get("refresh_current") == "1",
        )
        result = collector_history.load_history(
            target_id,
            days=days,
            team=team,
            current_plan=current_plan,
        )
        return jsonify(result)
    except ValueError as exc:
        return jsonify({"success": False, "error": str(exc)}), 400
    except collector_history.CollectorHistoryError as exc:
        return jsonify({"success": False, "error": str(exc)}), 503


@blueprint.route("/api/v1/executive_plan/workload-correlation", methods=["GET"])
def api_executive_plan_workload_correlation():
    """Link historical recommendations to ranked queries and observed trends."""
    if not collector_history.is_configured():
        return jsonify({"success": False, "error": "Executive Plan history is not configured."}), 404
    target_id = str(session.get("target_id") or "").strip()
    if not target_id:
        return jsonify({
            "success": False,
            "error": "Select a Collector target in Database connection settings first.",
        }), 400
    try:
        period = (request.args.get("period") or "30").strip().lower()
        days = None if period in {"all", "infinite", "infinit"} else int(period)
        window_hours = int(request.args.get("window_hours") or 24)
        if not collector_history.target_exists(target_id):
            return jsonify({"success": False, "error": "Unknown collector target."}), 404
        return jsonify(collector_history.load_workload_correlation(
            target_id, days=days, window_hours=window_hours
        ))
    except ValueError as exc:
        return jsonify({"success": False, "error": str(exc)}), 400
    except collector_history.CollectorHistoryError as exc:
        return jsonify({"success": False, "error": str(exc)}), 503


@blueprint.route("/api/v1/executive_plan/workload-measurement-analysis", methods=["POST"])
def api_workload_measurement_analysis():
    """Build the prompt used by the streaming chat for one Collector measurement."""
    if not collector_history.is_configured():
        return jsonify({"success": False, "error": "Collector history is not configured."}), 404
    target_id = str(session.get("target_id") or "").strip()
    if not target_id:
        return jsonify({"success": False, "error": "Select a Collector target first."}), 400
    payload = request.get_json(silent=True) or {}
    run_id = str(payload.get("run_id") or "").strip()
    if not run_id:
        return jsonify({"success": False, "error": "A measurement run_id is required."}), 400
    try:
        period = str(payload.get("period") or "30").strip().lower()
        days = None if period in {"all", "infinite", "infinit"} else int(period)
        result = collector_history.load_workload_correlation(target_id, days=days, window_hours=24)
        timeline = result.get("workload_timeline") or []
        index = next((
            i for i, point in enumerate(timeline)
            if str(point.get("run_id") or "") == run_id
        ), None)
        if index is None:
            return jsonify({"success": False, "error": "The selected measurement was not found."}), 404
        selected_point = timeline[index]
        prompt = collector_history.build_workload_measurement_prompt(
            selected_point, timeline[index - 1] if index > 0 else None
        )
        if payload.get("prompt_only") is True:
            return jsonify({
                "success": True,
                "prompt": prompt,
                "run_id": str(selected_point.get("run_id") or ""),
            })
        # Keep the existing JSON analysis response for API clients. The UI now
        # requests prompt_only and opens the generic streaming chat instead.
        markdown_text = llm.query_chatgpt(prompt, render_html=False)
        return jsonify({
            "success": True,
            "analysis_html": llm.render_markdown(markdown_text),
            "run_id": str(selected_point.get("run_id") or ""),
        })
    except ValueError as exc:
        return jsonify({"success": False, "error": str(exc)}), 400
    except collector_history.CollectorHistoryError as exc:
        return jsonify({"success": False, "error": str(exc)}), 503
    except Exception as exc:
        return jsonify({"success": False, "error": str(exc)}), 502


@blueprint.route("/api/v1/query_activity/history", methods=["GET"])
def api_query_activity_history():
    if not collector_history.is_configured():
        return jsonify({"success": False, "error": "Query history is not configured."}), 404
    if not session.get("db_name") and not session.get("db_uri"):
        return jsonify({"success": False, "error": "Database is not connected."}), 401

    try:
        target_id = str(session.get("target_id") or "").strip()
        if not target_id:
            raise ValueError("Select a Collector target in Database connection settings first.")
        if not collector_history.target_exists(target_id):
            return jsonify({"success": False, "error": "Unknown Collector target."}), 404
        return jsonify(query_history.load_query_history(request.args.get("queryid"), target_id))
    except ValueError as exc:
        return jsonify({"success": False, "error": str(exc)}), 400
    except collector_history.CollectorHistoryError as exc:
        return jsonify({"success": False, "error": str(exc)}), 503


@blueprint.route("/api/v1/query_ranking/performance", methods=["GET"])
def api_query_ranking_performance():
    if not collector_history.is_configured():
        return jsonify({"success": False, "error": "Query history is not configured."}), 404
    target_id = str(session.get("target_id") or "").strip()
    if not target_id:
        return jsonify({"success": False, "error": "Select a Collector target first."}), 400
    period = str(request.args.get("period") or "30").strip().lower()
    try:
        days = None if period == "all" else 0 if period == "latest" else int(period)
        if not collector_history.target_exists(target_id):
            return jsonify({"success": False, "error": "Unknown Collector target."}), 404
        return jsonify(query_history.load_performance_evolution(target_id, days=days))
    except ValueError as exc:
        return jsonify({"success": False, "error": str(exc)}), 400
    except collector_history.CollectorHistoryError as exc:
        return jsonify({"success": False, "error": str(exc)}), 503


@blueprint.route("/api/v1/global_advisor", methods=["GET"])
def api_global_advisor():
    try:
        data = request.get_json(force=True)

        if not data or "db_config" not in data:
            return jsonify({"error": "Missing 'db_config' in request body"}), 400
        db_config = data["db_config"]
        ranked_queries = api_helper.get_top_10_global_advisor_recommendations(db_config)
        return jsonify({"ranked_queries": ranked_queries})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@blueprint.route("/api/v1/dashboard/dev_advisor", methods=["GET"])
def api_dashboard_dev_advisor():
    try:
        if not session.get("db_name"):
            return jsonify({"status": "error", "error": "Database is not connected."}), 401

        result = api_helper.get_dev_advisor_dashboard(session)
        return jsonify(result)
    except Exception as e:
        return jsonify({"status": "error", "error": str(e)}), 500


@blueprint.route("/api/v1/dashboard/postgresql_version", methods=["GET"])
def api_dashboard_postgresql_version():
    try:
        if not session.get("db_name"):
            return jsonify({"status": "error", "error": "Database is not connected."}), 401

        result = api_helper.get_postgresql_version_advisor(session)
        return jsonify(result)
    except Exception as e:
        return jsonify({"status": "error", "error": str(e)}), 500


@blueprint.route("/api/v1/indexe_stats/<schemaname>/<indexname>", methods=["GET"])
def api_indexe_stats_by_schema(schemaname, indexname):
    """
    Return detailed statistics for one index identified by schema and index name.

    Example:
      /api/v1/indexe_stats/bookings/segments_pkey
    """
    conn = None

    try:
        if not session.get("db_host") and not session.get("db_uri"):
            return jsonify({
                "success": False,
                "error": "No database connection found in session."
            }), 400

        conn, status = database.connectdb(session)

        if conn is None or status != "OK":
            return jsonify({
                "success": False,
                "error": status or "Unable to connect to database."
            }), 500

        qualified_index_name = f"{schemaname}.{indexname}"

        result = indexe_helper.get_index_stats_by_name(
            conn,
            qualified_index_name
        )

        status_code = 200 if result.get("success") else 404
        return jsonify(result), status_code

    except Exception as exc:
        return jsonify({
            "success": False,
            "error": str(exc)
        }), 500

    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

@blueprint.route("/api/v1/table_indexe_stats/<schemaname>/<tablename>", methods=["GET"])
def api_table_indexe_stats(schemaname, tablename):
    """
    Return detailed statistics for all indexes attached to a table.

    Example:
      /api/v1/table_indexe_stats/public/orders
    """
    conn = None

    try:
        if not session.get("db_host") and not session.get("db_uri"):
            return jsonify({
                "success": False,
                "error": "No database connection found in session."
            }), 400

        conn, status = database.connectdb(session)

        if conn is None or status != "OK":
            return jsonify({
                "success": False,
                "error": status or "Unable to connect to database."
            }), 500

        result = indexe_helper.get_table_indexes_stats(
            conn,
            schemaname=schemaname,
            table_name=tablename
        )

        status_code = 200 if result.get("success") else 404
        return jsonify(result), status_code

    except Exception as exc:
        return jsonify({
            "success": False,
            "error": str(exc)
        }), 500

    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


@blueprint.route("/api/v1/fillfactor_checks/<schemaname>/<tablename>", methods=["GET"])
def api_fillfactor_checks(schemaname, tablename):
    """Run read-only checks that qualify a table fillfactor recommendation."""
    conn = None
    try:
        if not session.get("db_host") and not session.get("db_uri"):
            return jsonify({"success": False, "error": "No database connection found in session."}), 400
        conn, status = database.connectdb(session)
        if conn is None or status != "OK":
            return jsonify({"success": False, "error": status or "Unable to connect to database."}), 500
        return jsonify(fillfactor_advisor.run_fillfactor_checks(conn, schemaname, tablename)), 200
    except Exception as exc:
        return jsonify({"success": False, "error": str(exc)}), 500
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


@blueprint.route("/api/v1/database_indexe_stats", methods=["GET"])
@blueprint.route("/api/v1/database_indexes_stats", methods=["GET"])
def api_database_indexe_stats():
    """
    Return detailed statistics for all user indexes in the connected database.

    PostgreSQL internal schemas and information_schema are excluded.

    Example:
      /api/v1/database_indexe_stats
      /api/v1/database_indexes_stats
    """
    conn = None

    try:
        if not session.get("db_host") and not session.get("db_uri"):
            return jsonify({
                "success": False,
                "error": "No database connection found in session."
            }), 400

        conn, status = database.connectdb(session)

        if conn is None or status != "OK":
            return jsonify({
                "success": False,
                "error": status or "Unable to connect to database."
            }), 500

        result = indexe_helper.get_database_indexes_stats(conn)
        return jsonify(result), 200

    except Exception as exc:
        return jsonify({
            "success": False,
            "error": str(exc)
        }), 500

    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


@blueprint.route("/api/v1/database_schema_llm_context", methods=["GET"])
def api_database_schema_llm_context():
    """
    Return a compact database schema relationship digest for LLM analysis.

    The digest includes PK/FK/UNIQUE information, FK index coverage, and
    table-level pg_stat / pg_statio statistics for user tables.

    Example:
      /api/v1/database_schema_llm_context
    """
    conn = None

    try:
        if not session.get("db_host") and not session.get("db_uri"):
            return jsonify({
                "success": False,
                "error": "No database connection found in session."
            }), 400

        conn, status = database.connectdb(session)

        if conn is None or status != "OK":
            return jsonify({
                "success": False,
                "error": status or "Unable to connect to database."
            }), 500

        table_workload = query_table_stats.load_top_table_workload(session, limit=None)
        result = schema_helper.get_database_schema_llm_context(
            conn,
            table_workload=table_workload,
        )
        return jsonify(result), 200

    except Exception as exc:
        return jsonify({
            "success": False,
            "error": str(exc)
        }), 500

    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


@blueprint.route("/api/v1/table_column_usage/<schema_name>/<table_name>", methods=["GET"])
def api_table_column_usage(schema_name, table_name):
    """Return pg_stat_statements usage observations for a table and its columns."""
    conn = None
    try:
        conn, status = database.connectdb(session)
        if conn is None or status != "OK":
            return jsonify({"success": False, "error": status or "Unable to connect to database."}), 500
        with conn.cursor() as cursor:
            cursor.execute(
                """
                SELECT a.attname
                FROM pg_catalog.pg_attribute AS a
                JOIN pg_catalog.pg_class AS c ON c.oid = a.attrelid
                JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
                WHERE n.nspname = %s AND c.relname = %s
                  AND a.attnum > 0 AND NOT a.attisdropped
                ORDER BY a.attnum
                """,
                (schema_name, table_name),
            )
            columns = [row[0] for row in cursor.fetchall()]
        if not columns:
            return jsonify({"success": False, "error": "Table not found or no columns available."}), 404
        result = query_column_usage.build_table_usage(
            database.get_top_queries(session), schema_name, table_name, columns
        )
        return jsonify(result), 200
    except Exception as exc:
        return jsonify({"success": False, "error": str(exc)}), 500
    finally:
        if conn is not None:
            conn.close()


@blueprint.route("/api/v1/table_column_statistics/<schema_name>/<table_name>", methods=["GET"])
def api_table_column_statistics(schema_name, table_name):
    """Return readable pg_stats values for one table."""
    conn = None
    try:
        conn, status = database.connectdb(session)
        if conn is None or status != "OK":
            return jsonify({"success": False, "error": status or "Unable to connect to database."}), 500
        result = column_statistics.load_column_statistics(conn, schema_name, table_name)
        if not result["columns"]:
            return jsonify({"success": False, "error": "No pg_stats data found. Run ANALYZE on this table first."}), 404
        return jsonify(result), 200
    except Exception as exc:
        return jsonify({"success": False, "error": str(exc)}), 500
    finally:
        if conn is not None:
            conn.close()


@blueprint.route("/api/v1/table_statistics", methods=["GET"])
def api_table_statistics():
    """Return the pg_stat_all_tables row for one table."""
    schema_name = request.args.get("schema")
    table_name = request.args.get("table")
    if not schema_name or not table_name:
        return jsonify({"error": "Schema and table names are required."}), 400

    conn = None
    try:
        conn, status = database.connectdb(session)
        if conn is None or status != "OK":
            return jsonify({"error": "Unable to connect to database."}), 500
        statistics = table_statistics.load_table_statistics(conn, schema_name, table_name)
        if not statistics:
            return jsonify({"error": "No pg_stat_all_tables row found for this table."}), 404
        return jsonify({"statistics": statistics})
    except Exception:
        return jsonify({"error": "Unable to load table statistics."}), 500
    finally:
        if conn is not None:
            conn.close()
