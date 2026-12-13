# -*- encoding: utf-8 -*-
"""Routes for table-level LLM helpers and table rewrite tools."""

import re
import traceback

from apps.home import blueprint
from flask import jsonify, redirect, render_template, request, send_file, session

from . import config
from . import collector_history
from . import column_statistics
from . import database
from . import ddl
from . import graph_table
from . import llm
from . import report_pdf
from . import table_statistics
from . import tetris


@blueprint.route('/llm-chat', methods=['POST'])
def llm_chat():
    """Open the generic streaming chat for a prompt prepared by another feature."""
    has_database = bool(session.get("db_name") or session.get("db_uri"))
    has_collector_target = bool(
        collector_history.is_configured() and str(session.get("target_id") or "").strip()
    )
    if not has_database and not has_collector_target:
        return redirect("/database.html")
    prompt = (request.form.get("llm_prompt") or "").strip()
    if not prompt:
        return render_template(
            "home/page-500.html",
            err="The LLM prompt is empty.",
            traceback_text="No prompt was provided to the LLM chat.",
        ), 400
    title = (request.form.get("title") or "").strip()[:200] or "LLM analysis"
    return render_template(
        "home/llm_chat.html",
        title=title,
        llm_prompt=prompt,
    )


@blueprint.route('/llm-chat/export.pdf', methods=['POST'])
def export_llm_chat_pdf():
    """Export the browser's current prompt and conversation as a PDF."""
    has_database = bool(session.get("db_name") or session.get("db_uri"))
    has_collector_target = bool(
        collector_history.is_configured() and str(session.get("target_id") or "").strip()
    )
    if not has_database and not has_collector_target:
        return jsonify({"error": "Connect a database or select a Collector target."}), 401

    payload = request.get_json(silent=True) or {}
    title = str(payload.get("title") or "LLM conversation").strip()[:200]
    initial_prompt = payload.get("prompt")
    messages = payload.get("messages")
    if not isinstance(initial_prompt, str) or not initial_prompt.strip():
        return jsonify({"error": "The initial prompt is required."}), 400
    if not isinstance(messages, list) or len(messages) > 80:
        return jsonify({"error": "The conversation must contain at most 80 messages."}), 400

    normalized_messages = []
    total_chars = len(initial_prompt)
    for message in messages:
        if not isinstance(message, dict) or message.get("role") not in ("user", "assistant"):
            return jsonify({"error": "Messages must have a user or assistant role."}), 400
        content = message.get("content", "")
        thinking = message.get("thinking", "")
        if not isinstance(content, str) or not isinstance(thinking, str):
            return jsonify({"error": "Message content and thinking text must be strings."}), 400
        if message["role"] == "user" and not content.strip():
            return jsonify({"error": "User messages cannot be empty."}), 400
        total_chars += len(content) + len(thinking)
        if total_chars > 1_000_000:
            return jsonify({"error": "The conversation exceeds the PDF export size limit."}), 413
        normalized_messages.append({
            "role": message["role"],
            "content": content,
            "thinking": thinking,
        })

    try:
        pdf = report_pdf.build_llm_chat_pdf(title, initial_prompt, normalized_messages)
        filename_part = re.sub(r"[^A-Za-z0-9_-]+", "-", title).strip("-_")[:60]
        filename = f"pgassistant-llm-chat-{filename_part or 'conversation'}.pdf"
        return send_file(
            pdf, mimetype="application/pdf", as_attachment=True,
            download_name=filename,
        )
    except Exception:
        traceback.print_exc()
        return jsonify({"error": "Unable to generate the conversation PDF."}), 500


@blueprint.route('/table_llm/<schema>/<tablename>', methods=['GET','POST'])
def llm_table(schema: str, tablename:str):
    tables = []
    tables.append (f"{schema}.{tablename}")
    ddl_str = ddl.generate_tables_ddl(tables=tables, database=database.get_resolved_database_name(session), host=session["db_host"], user=session["db_user"],port=session["db_port"],password=session["db_password"])
    table_stats = None
    column_stats = None
    conn, status = database.connectdb(session)
    try:
        if conn is not None and status == "OK":
            try:
                table_stats = table_statistics.load_table_statistics(conn, schema, tablename)
            except Exception as exc:
                print(f"Unable to load table activity statistics for {schema}.{tablename}: {exc}")
            try:
                column_stats = column_statistics.load_column_statistics(conn, schema, tablename)
            except Exception as exc:
                print(f"Unable to load column statistics for {schema}.{tablename}: {exc}")
    finally:
        if conn is not None:
            conn.close()
    llm_prompt = llm.analyze_table_format(
        ddl=ddl_str,
        table_stats=table_stats,
        column_stats=column_stats,
    )
    if request.method == 'GET':
        mermaid_graph=graph_table.generate_mermaid_table_dependencies_erdiagram(session, f"{schema}.{tablename}")
        return render_template('home/primary_key_llm.html', sql_text=ddl.sql_to_html(ddl_str), table_name=f"{schema}.{tablename}", llm_prompt=llm_prompt, mermaid_code=mermaid_graph, title=f"Analyze table definition for {schema}.{tablename}")
    else:
        return render_template(
            "home/llm_chat.html",
            title=f"Analyze table definition for {schema}.{tablename}",
            llm_prompt=llm_prompt,
        )

@blueprint.route('/table_llm_guidelines/<schema>/<tablename>', methods=['GET','POST'])
def llm_table_guidelines(schema: str, tablename:str):
    tables = []
    tables.append (f"{schema}.{tablename}")
    ddl_str = ddl.generate_tables_ddl(tables=tables, database=database.get_resolved_database_name(session), host=session["db_host"], user=session["db_user"],port=session["db_port"],password=session["db_password"])
    llm_prompt = llm.analyze_with_sql_quide(ddl=ddl_str, guidelines=config.get_config_value("LLM_SQL_GUIDELINES"))
    if request.method == 'GET':
        mermaid_graph=graph_table.generate_mermaid_table_dependencies_erdiagram(session, f"{schema}.{tablename}")
        return render_template('home/primary_key_llm.html', sql_text=ddl.sql_to_html(ddl_str), table_name=f"{schema}.{tablename}", mermaid_code=mermaid_graph, llm_prompt=llm_prompt, title=f"Analyze SQL conventions for {schema}.{tablename}")
    else:
        return render_template(
            "home/llm_chat.html",
            title=f"Analyze SQL conventions for {schema}.{tablename}",
            llm_prompt=llm_prompt,
        )

@blueprint.route('/table_tetris/<schema>/<tablename>', methods=['GET'])
def tetris_table(schema: str, tablename:str):
    try:
        tables = []
        tables.append (f"{schema}.{tablename}")
        ddl_str = ddl.generate_tables_ddl(tables=tables, database=database.get_resolved_database_name(session), host=session["db_host"], user=session["db_user"],port=session["db_port"],password=session["db_password"])
        
        tetris_sql = database.get_query_by_id('tetris_play')
        tetris_sql = tetris_sql['sql'].replace('$1', schema).replace('$2', tablename)
        tetris_result = database.generic_select_with_sql(session, tetris_sql)
        tetris_result_sql = "-- Create Tetris table DDL and copy source data\n" +tetris_result[0]['create_table_tetris_ddl']
        tetris_result_sql = tetris_result_sql.replace("\\n", "\n")
        tetris_result_sql += "\n\n" + "-- Alter table with constraints and indexes\n" + tetris.extract_post_create_ddl(ddl_str, schema, tablename)
        tetris_result_sql += "\n\n" + """
    -- pgAssistant notice:
    -- The final table swap (dropping the original table and renaming the _tetris table)
    -- is NOT automatically generated.
    --
    -- Renaming a table may NOT have the expected effect:
    -- dependencies such as foreign keys, views, or application references
    -- may still point to the original table (renamed), not the new one.
    --
    -- You may need to:
    --   - drop and recreate foreign keys
    --   - drop and recreate dependent views
    --   - validate application dependencies
    --
    -- Please review and execute the final migration steps manually.
    """
        tetris_result_sql=ddl.sql_to_html(tetris_result_sql)
        
        return render_template('home/tetris.html', sql_text=ddl.sql_to_html(ddl_str), table_name=f"{schema}.{tablename}", tetris=tetris_result_sql, title=f"Postgres column Tetris for {schema}.{tablename}")
    except Exception as e1:
        tb = traceback.format_exc()
        print(tb)
        return render_template('home/page-500.html', err=e1, traceback_text=tb), 500
