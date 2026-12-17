# -*- encoding: utf-8 -*-
"""Routes related to query analysis."""

import json
import math
import traceback

import psycopg2

from apps.home import blueprint
from flask import render_template, request, session, redirect
from jinja2 import TemplateNotFound

from . import analyze_advisor
from . import database
from . import dbanalyze
from . import ddl
from . import graph
from . import llm
from . import sqlhelper

_PLAN_REASONS = {
    "42P18": "PostgreSQL could not infer a parameter type from the query.",
    "42P08": "A parameter has an ambiguous type in this query.",
    "42725": "More than one function or operator matches the supplied argument types.",
    "42804": "PostgreSQL could not resolve compatible data types for this expression.",
    "42883": "No function or operator matches this name and these argument types.",
    "42846": "PostgreSQL cannot convert between the specified types.",
    "42601": "Check the syntax of the normalized SQL, including parameter placeholders.",
    "42501": "The current database role lacks a required permission.",
    "42P01": "Check the relation name, schema and search path in the current database.",
    "42703": "Check the column names in the current database.",
    "0A000": "This PostgreSQL server does not support a feature used by this request.",
    "57014": "Planning was canceled, possibly because of a statement timeout.",
}


def _generic_plan_error(error=None):
    """Expose the server's primary diagnostic without the SQL or traceback."""
    code = error.pgcode if error is not None else None
    if not code or code.startswith("08"):
        return {
            "title": "Generic plan unavailable",
            "reason": "pgAssistant could not retrieve a plan. Check the database connection and try again.",
            "code": code,
        }
    return {
        "title": "PostgreSQL could not generate a generic plan",
        "code": code,
        "message": error.diag.message_primary,
        "reason": _PLAN_REASONS.get(code),
        "type_issue": code in {"42P18", "42P08", "42725", "42804", "42883"},
    }


@blueprint.route('/analyze/<querid>', methods=['GET', 'POST'])
def analyze_query(querid):
    try:
        chatgpt = ""
        genius_parameters = {}
        if session.get("db_name"):
            rows = []
            tables_and_columns = {}
            statistics = {}
            mermaid_code = None
            queryplan = None
            plan_text = None
            advisor_result = None
            column_statistics = None
            plan_mode = None
            plan_error = None
            try:
                pg_major_version = int(str(session.get("version") or 0).split(".")[0])
            except (TypeError, ValueError):
                pg_major_version = 0
            generic_plan_available = pg_major_version >= 16
            active_database = database.get_resolved_database_name(session)

            # Clear any previous analyze-derived table list when opening a new query page (optional but recommended)
            prev_qid = session.get("analyze_querid")
            if prev_qid != querid:
                session.pop("analyze_tables", None)
                session.pop("full_query", None)
                session["analyze_querid"] = querid

            # get informations from pg_stat_statements by queryid
            sql_query = database.get_pgstat_query_by_id(session, querid)
            if not sql_query or not sql_query.strip():
                return render_template(
                    'home/page-404.html',
                    err=f"Query ID {querid} was not found in pg_stat_statements.",
                ), 404

            if not sqlhelper.can_analyze_query(sql_query):
                return (
                    "Query Analyze requires a single SELECT, INSERT, UPDATE or DELETE "
                    "statement without an EXPLAIN prefix.",
                    400,
                )

            tables = sqlhelper.get_tables(sql_query)

            # extract parameters list
            parameters = [
                f"${param}"
                for param in sqlhelper.extract_ordered_parameters(sql_query)
            ]

            if request.method == 'POST':
                action = request.form.get('action')

                if action == 'generic_plan':
                    if not generic_plan_available:
                        raise ValueError("Generic plan requires PostgreSQL 16 or newer.")

                    plan_mode = "generic"
                    sql_query = sqlhelper.normalize_query_for_parameter_analysis(sql_query)
                    sql_query_analyze = f"EXPLAIN (GENERIC_PLAN TRUE, VERBOSE TRUE, SETTINGS TRUE, FORMAT JSON) {sql_query}"

                else:
                    plan_mode = "analyze"
                    params = {}
                    for key, val in request.form.items():
                        # Verify parameters ($1, $2, ...)
                        if key.startswith('$'):
                            param_index = int(key[1:])  # Convert '$1' to 1
                            if val is None or val.strip() == '':
                                val = 'NULL'
                            params[param_index] = val  # Add to dictionary

                    sql_query = sqlhelper.replace_query_parameters(sql_query, params)
                    sql_query_analyze = f"EXPLAIN (ANALYZE, BUFFERS, WAL, VERBOSE, SETTINGS, FORMAT JSON) {sql_query}"

                if action in ('analyze', 'generic_plan'):
                    try:
                        rows = database.generic_select_with_sql(session, sql_query_analyze)
                    except psycopg2.Error as error:
                        if action != 'generic_plan':
                            raise
                        plan_error = _generic_plan_error(error)
                    if action == 'generic_plan' and not rows and not plan_error:
                        plan_error = _generic_plan_error()

                if action in ('analyze', 'generic_plan') and not plan_error:
                    parameters = {}

                    session["full_query"] = sql_query  # Store the full query with parameters in session

                    # get statistics from EXPLAIN ANALYZE result
                    queryplan = rows[0]["QUERY PLAN"]

                    try:
                        advisor_result = analyze_advisor.analyze_plan_for_safe_indexes(
                            queryplan, session, querid, query_text=sql_query
                        )

                        # ------------------------------------------------------------
                        # SORT ONLY BY CONFIDENCE (safe > review > none)
                        # ------------------------------------------------------------
                        if advisor_result and advisor_result.get("recommendations"):

                            priority = {
                                "safe": 0,
                                "review": 1,
                                "none": 2,
                            }
                            advisor_result["recommendations"] = sorted(
                                advisor_result["recommendations"],
                                key=lambda r: priority.get(r.get("confidence"), 99)
                            )
                        #analyze_advisor.pretty_print_analysis(advisor_result)
                        column_statistics=analyze_advisor.get_columns_statistics(advisor_result)

                    except Exception as e:
                        advisor_result = None
                        print("Error during advisor analysis:", e)

                    if isinstance(queryplan, str):
                        plan_text = queryplan
                    else:
                        plan_text = json.dumps(queryplan, indent=2, ensure_ascii=False)

                    statistics = dbanalyze.decode_explain_json_with_buffers(
                        rows[0]["QUERY PLAN"],
                        include_top_nodes=True,
                        top_n=20
                    )

                    # ✅ Store the table list from decode_explain_json_with_buffers into session
                    # dbanalyze.tables_from_decode_stats(stats) returns ["schema.table", ...]
                    tables_from_analyze = dbanalyze.tables_from_decode_stats(statistics)
                    tables_from_sql = sqlhelper.get_tables(sql_query)
                    tables = dbanalyze.union_tables(tables_from_analyze, tables_from_sql)
                    session["analyze_tables"] = tables  # Store the table list in session for later use (e.g., LLM, DDL)

                    chatgpt = llm.get_llm_query_for_query_analyze(
                        db_config=session,
                        sql_query=sql_query_analyze,
                        rows=rows,
                        database=active_database,
                        host=session["db_host"],
                        user=session["db_user"],
                        port=session["db_port"],
                        password=session["db_password"],
                        table_genius=tables,
                        column_statistics=column_statistics
                    )

                    # generate mermaid code
                    mermaid_code, err = graph.build_mermaid_erd_from_explain_stats(statistics, session)
                elif action == 'chatgpt':
                    posted_prompt = (request.form.get("chatgpt") or "").strip()
                    return render_template(
                        "home/llm_chat.html",
                        title=f"Analyze query {querid}",
                        llm_prompt=posted_prompt,
                    )

                elif action == 'ddl':
                    # ✅ Use the same table list as the LLM (derived from ANALYZE if available)
                    tables_from_analyze = session.get("analyze_tables")
                    tables_from_sql = sqlhelper.get_tables(sql_query)
                    tables = dbanalyze.union_tables(tables_from_analyze, tables_from_sql)

                    sql_text = ddl.generate_tables_ddl(
                        tables=tables,
                        database=active_database,
                        host=session["db_host"],
                        user=session["db_user"],
                        port=session["db_port"],
                        password=session["db_password"]
                    )
                    sql_text = ddl.sql_to_html(sql_text)
                    return render_template('home/ddl.html', sql_text=sql_text, tables=tables, query=sql_query)

            if request.method == 'GET' or plan_error:
                # Restore parameter suggestions when returning to the form.
                try:
                    genius_parameters = sqlhelper.get_genius_parameters(sql_query, session)
                    #print("Genius parameters extracted:", genius_parameters)
                except Exception:
                    genius_parameters = []

            def fmt_ms(x):
                if x is None:
                    return "—"
                return f"{x:.2f} ms" if x < 1000 else f"{x/1000:.2f} s"

            def fmt_pct(x):
                if x is None:
                    return "—"
                return f"{x:.2f}%"

            def fmt_int(x):
                if x is None:
                    return "—"
                # self_rows can be float in EXPLAIN ANALYZE
                if isinstance(x, (int, float)) and not math.isnan(x):
                    return str(int(round(x)))
                return str(x)

            return render_template(
                'home/analyze.html',
                parameters=parameters,
                query=sql_query,
                rows=rows,
                description='Analyze query',
                chatgpt=chatgpt,
                tables=tables,
                genius_parameters=genius_parameters,
                analyze_explain_row=sqlhelper.analyze_explain_row,
                result=statistics,
                fmt_ms=fmt_ms,
                fmt_pct=fmt_pct,
                fmt_int=fmt_int,
                mermaid_code=mermaid_code,
                advisor_result=advisor_result,
                queryplan=plan_text,
                generic_plan_available=generic_plan_available,
                plan_error=plan_error,
                plan_mode=plan_mode
            )
        else:
            dbinfo = {}
            return redirect("/database.html")
    except TemplateNotFound:
        return render_template('home/page-404.html'), 404
    except Exception as e1:
        tb = traceback.format_exc()
        print(tb)
        return render_template('home/page-500.html', err=e1, traceback_text=tb), 500
