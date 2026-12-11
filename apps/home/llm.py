"""Query LLM services and build prompts for PostgreSQL query and schema analysis."""

import os
import requests
import markdown
import pymdownx
import re
import json
from urllib.parse import urlparse, urlunparse, urljoin

from openai import DefaultHttpxClient, OpenAI
from .ddl import generate_tables_ddl
from .sqlhelper import get_tables
from .config import get_config_bool, get_config_value
from .database import get_pg_tune_parameter
from .database import fetch_table_stats
from .database import fetch_foreign_key_index_coverage
from .llm_helper import detect_model_family, estimate_tokens, choose_ctx_for_unlimited_output, MODEL_CTX_LIMITS


def get_default_ollama_parameters(model_llm: str | None) -> dict:
    """Return the request parameters currently selected by pgAssistant for Ollama."""
    family = detect_model_family(model_llm)
    parameters = {
        "temperature": 0.2,
        "options": {
            "num_predict": -1,
            "num_ctx": MODEL_CTX_LIMITS.get(family, MODEL_CTX_LIMITS["unknown"]),
        },
    }
    if family.startswith("gpt-oss"):
        parameters["think"] = "low"
    if family in ("qwen3.6", "qwen3.5"):
        parameters["think"] = False
        parameters["thinking"] = False
    elif family == "qwen3":
        # Explicit null preserves Ollama's model-defined default and shows the
        # configurable thinking field in the settings JSON.
        parameters["think"] = None
    return parameters


def _merge_request_parameters(defaults: dict, overrides: dict) -> dict:
    """Recursively overlay saved parameters while preserving unspecified defaults."""
    merged = dict(defaults)
    for key, value in overrides.items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = _merge_request_parameters(merged[key], value)
        else:
            merged[key] = value
    return merged


def _load_request_parameters(config_key: str) -> dict:
    value = get_config_value(config_key, {})
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, dict) else {}
        except json.JSONDecodeError:
            return {}
    return {}


def iter_chatgpt_response(messages):
    """Yield (kind, text) chunks from the model's thinking and answer streams."""
    api_key = get_config_value("OPENAI_API_KEY", None)
    local_llm = get_config_value("LOCAL_LLM_URI", None)
    model_llm = get_config_value("OPENAI_API_MODEL", None)
    verify_ssl = get_config_bool("LLM_VERIFY_SSL", True)
    if not model_llm:
        raise ValueError("No LLM model is configured. Select a model in LLM Settings.")
    if not api_key and not local_llm:
        raise ValueError("No OpenAI API key or compatible LLM endpoint is configured.")
    messages = [
        {"role": "system", "content": "You are a Postgresql database expert"},
        *messages,
    ]

    use_ollama = (
        local_llm
        and check_ollama_status(local_llm, verify_ssl=verify_ssl) == "ollama"
    )

    if use_ollama:
        family = detect_model_family(model_llm)
        payload_parameters = _merge_request_parameters(
            get_default_ollama_parameters(model_llm),
            _load_request_parameters("LLM_OLLAMA_PARAMETERS"),
        )
        payload = {
            "model": model_llm,
            "messages": messages,
            "stream": True,
            **payload_parameters,
        }
        root = extract_root_uri(local_llm)
        url = urljoin(root if root.endswith("/") else root + "/", "api/chat")
        response = requests.post(
            url,
            json=payload,
            timeout=600,
            verify=verify_ssl,
            stream=True,
        )
        try:
            if response.status_code != 200:
                raise Exception(f"Ollama API error: {response.status_code} - {response.text[:2000]}")
            emitted = False
            done_reason = None
            for line in response.iter_lines(chunk_size=1):
                if not line:
                    continue
                if isinstance(line, bytes):
                    line = line.decode("utf-8")
                event = json.loads(line)
                message = event.get("message") or {}
                thinking = message.get("thinking") or ""
                if thinking:
                    yield ("thinking", thinking)
                content = message.get("content") or ""
                if content:
                    emitted = True
                    yield ("content", content)
                if event.get("done"):
                    done_reason = event.get("done_reason")
            if not emitted:
                raise Exception("Ollama returned an empty response.")
            if done_reason == "length":
                yield (
                    "content",
                    "\n\n> **Warning:** Ollama stopped because the model/context limit was reached. "
                    "The response may be incomplete."
                )
        finally:
            response.close()
        return

    client_options = {"api_key": api_key or "none", "timeout": 600.0}
    if local_llm:
        client_options["base_url"] = local_llm.rstrip("/") + "/"
    if not verify_ssl:
        client_options["http_client"] = DefaultHttpxClient(verify=False)
    client = OpenAI(**client_options)
    openai_parameters = _load_request_parameters("LLM_OPENAI_PARAMETERS")
    request_options = {"extra_body": openai_parameters} if openai_parameters else {}
    stream = client.chat.completions.create(
        model=model_llm,
        messages=messages,
        stream=True,
        **request_options,
    )
    try:
        emitted = False
        finish_reason = None
        for event in stream:
            choices = getattr(event, "choices", None) or []
            for choice in choices:
                delta = getattr(choice, "delta", None)
                thinking = None
                if delta is not None:
                    thinking = getattr(delta, "reasoning_content", None)
                    if thinking is None:
                        thinking = getattr(delta, "reasoning", None)
                    if thinking is None:
                        thinking = getattr(delta, "thinking", None)
                if isinstance(thinking, list):
                    thinking = "".join(
                        str(getattr(part, "text", None) or (part.get("text") if isinstance(part, dict) else "") or "")
                        for part in thinking
                    )
                if isinstance(thinking, str) and thinking:
                    yield ("thinking", thinking)
                content = getattr(delta, "content", None) if delta is not None else None
                if isinstance(content, list):
                    content = "".join(
                        str(getattr(part, "text", None) or (part.get("text") if isinstance(part, dict) else "") or "")
                        for part in content
                    )
                if isinstance(content, str) and content:
                    emitted = True
                    yield ("content", content)
                finish_reason = getattr(choice, "finish_reason", None) or finish_reason
        if not emitted:
            raise Exception("The OpenAI-compatible endpoint returned an empty response.")
        if finish_reason == "length":
            yield (
                "content",
                "\n\n> **Warning:** The LLM provider stopped at its model or context limit. "
                "The response may be incomplete.",
            )
    finally:
        close_stream = getattr(stream, "close", None)
        if callable(close_stream):
            close_stream()


def extract_root_uri(uri):
    """
    Extracts the root URI: scheme + host + port, discarding any path/query.

    Args:
        uri (str): A full URI (e.g., http://localhost:11434/v1/chat)

    Returns:
        str: The root URI (e.g., http://localhost:11434/)
    """
    parsed = urlparse(uri)
    root = urlunparse((parsed.scheme, parsed.netloc, '/', '', '', ''))
    return root

def check_ollama_status(base_uri=None, timeout=2, verify_ssl=True):
    """
    Checks whether an Ollama server is running at the specified base URI.

    Args:
        base_uri (str): URI to check. If None, uses the LOCAL_LLM_URI env variable.
        timeout (int): Timeout for the HTTP request in seconds.

    Returns:
        str: One of:
            - "ollama"       → Ollama is running
            - "not_ollama"   → Server is reachable but does not appear to be Ollama
            - "unreachable"  → Failed to connect to the server
    """
    base_uri = base_uri or get_config_value('LOCAL_LLM_URI')
    if not base_uri:
        raise ValueError("No URI provided and LOCAL_LLM_URI is not set.")

    root_uri = extract_root_uri(base_uri)

    try:
        response = requests.get(root_uri, timeout=timeout, verify=verify_ssl)
        if response.status_code == 200 and "Ollama is running" in response.text:
            return "ollama"
        else:
            return "not_ollama"
    except requests.RequestException:
        return "unreachable"
    
def fix_code_blocks(text: str) -> str:
    # 1. Remove any language specifier after ``` (e.g. ```sql → ```)
    #text = re.sub(r'```[a-zA-Z0-9_+-]*', '```', text)

    # 2. Ensure every opened block is closed
    opens = len(re.findall(r'```', text))
    if opens % 2 != 0:  # odd number of fences → add closing fence
        text += "\n```"
    
    # 3. Systematically add a newline before each code fence
    text = re.sub(r'```', r'\n```', text)

    return text

def _ollama_post(
    root: str,
    path: str,
    payload: dict,
    timeout: int = 600,
    verify_ssl: bool = True,
) -> dict:
    url = urljoin(root if root.endswith("/") else root + "/", path.lstrip("/"))
    r = requests.post(url, json=payload, timeout=timeout, verify=verify_ssl)
    if r.status_code != 200:
        raise Exception(f"Ollama API error: {r.status_code} - {r.text[:2000]}")
    try:
        return r.json()
    except Exception:
        raise Exception(f"Ollama API returned non-JSON: {r.text[:2000]}")


def _extract_openai_output(completion) -> tuple[str, str | None]:
    """Extract assistant text and finish reason from a chat completion."""
    choices = getattr(completion, "choices", None) or []
    if not choices:
        raise Exception("The OpenAI-compatible endpoint returned no completion choice.")
    choice = choices[0]
    message = getattr(choice, "message", None)
    content = getattr(message, "content", None) if message is not None else None
    if isinstance(content, list):
        content = "".join(
            str(getattr(part, "text", None) or (part.get("text") if isinstance(part, dict) else "") or "")
            for part in content
        )
    output = str(content or "")
    if not output.strip():
        raise Exception("The OpenAI-compatible endpoint returned an empty response.")
    return output, getattr(choice, "finish_reason", None)

def query_chatgpt(question, render_html=True):
    api_key = get_config_value('OPENAI_API_KEY', None)
    local_llm = get_config_value('LOCAL_LLM_URI', None)
    model_llm = get_config_value('OPENAI_API_MODEL', None)
    verify_ssl = get_config_bool('LLM_VERIFY_SSL', True)

    use_ollama = (
        local_llm
        and check_ollama_status(local_llm, verify_ssl=verify_ssl) == "ollama"
    )
    system_msg = "You are a Postgresql database expert"

    if use_ollama:
        # Token estimate on a chat-like serialization (approx)
        prompt = f"{system_msg}\n\n{question}"
        prompt_tokens = estimate_tokens(prompt)

        family = detect_model_family(model_llm)
        defaults = get_default_ollama_parameters(model_llm)
        payload_parameters = _merge_request_parameters(
            defaults,
            _load_request_parameters("LLM_OLLAMA_PARAMETERS"),
        )
        num_ctx = (payload_parameters.get("options") or {}).get("num_ctx")
        ctx_limit, mode = choose_ctx_for_unlimited_output(model_llm, prompt_tokens)

        print(
            f"Using native Ollama API "
            f"(model={model_llm}, family={family}, est_prompt_tokens={prompt_tokens}, "
            f"num_ctx={num_ctx}/{ctx_limit}, num_predict="
            f"{(payload_parameters.get('options') or {}).get('num_predict')}), mode={mode}, "
            f"think={payload_parameters.get('think')}"
        )

        root = extract_root_uri(local_llm)

        payload = {
            "model": model_llm,
            "stream": False,
            "messages": [
                {"role": "system", "content": system_msg},
                {"role": "user", "content": question},
            ],
            **payload_parameters,
        }

        # 1) normal call
        data = _ollama_post(
            root,
            "/api/chat",
            payload,
            timeout=600,
            verify_ssl=verify_ssl,
        )

        # Ollama /api/chat returns: {"message":{"role":"assistant","content":"..."}, "done":..., "done_reason":...}
        output = ((data.get("message") or {}).get("content")) or ""
        done_reason = data.get("done_reason")

        # 2) retry if empty/whitespace
        if not output.strip():
            diag = {
                "done": data.get("done"),
                "done_reason": data.get("done_reason"),
                "eval_count": data.get("eval_count"),
                "prompt_eval_count": data.get("prompt_eval_count"),
                # optional: helps confirm "thinking ate the budget" on GPT-OSS
                "has_thinking": ("thinking" in data) or ("thinking" in (data.get("message") or {})),
            }
            print(f"Empty Ollama output. diag={diag}. Retrying with smaller num_predict...")

            payload2 = payload.copy()
            if isinstance(payload2.get("options"), dict):
                payload2["options"] = payload2["options"].copy()
                payload2["options"].pop("num_predict", None)

            data2 = _ollama_post(
                root,
                "/api/chat",
                payload2,
                timeout=600,
                verify_ssl=verify_ssl,
            )
            output = (((data2.get("message") or {}).get("content")) or "")
            done_reason = data2.get("done_reason")

            if not output.strip():
                diag2 = {
                    "done": data2.get("done"),
                    "done_reason": data2.get("done_reason"),
                    "eval_count": data2.get("eval_count"),
                    "prompt_eval_count": data2.get("prompt_eval_count"),
                    "has_thinking": ("thinking" in data2) or ("thinking" in (data2.get("message") or {})),
                }
                raise Exception(f"Ollama returned empty output twice. diag1={diag}, diag2={diag2}")

        if done_reason == "length":
            output += (
                "\n\n> **Warning:** Ollama stopped because the model/context limit was reached. "
                "pgAssistant did not apply an output cap, but the provider still ended the generation."
            )

    else:
        if not model_llm:
            raise ValueError("No LLM model is configured. Select a model in LLM Settings.")
        if not api_key and not local_llm:
            raise ValueError("No OpenAI API key or compatible LLM endpoint is configured.")

        client_options = {
            "api_key": api_key or "none",
            "timeout": 600.0,
        }
        if local_llm:
            client_options["base_url"] = local_llm.rstrip("/") + "/"
        if not verify_ssl:
            client_options["http_client"] = DefaultHttpxClient(verify=False)
        client = OpenAI(**client_options)
        openai_parameters = _load_request_parameters("LLM_OPENAI_PARAMETERS")
        request_options = {"extra_body": openai_parameters} if openai_parameters else {}
        completion = client.chat.completions.create(
            model=model_llm,
            messages=[
                {"role": "system", "content": system_msg},
                {"role": "user", "content": question},
            ],
            **request_options,
        )
        output, finish_reason = _extract_openai_output(completion)
        if finish_reason == "length":
            output += (
                "\n\n> **Warning:** The LLM provider stopped because the model or "
                "context limit was reached. The response may be incomplete."
            )

    md_text = fix_code_blocks(output)

    if not render_html:
        return md_text

    html = markdown.markdown(
        md_text,
        extensions=["pymdownx.superfences", "pymdownx.highlight", "extra"],
        extension_configs={
            "pymdownx.highlight": {"use_pygments": True, "guess_lang": False, "linenums": False},
            "pymdownx.superfences": {},
        },
        output_format="html5",
    )
    return html

def render_markdown(md_text: str) -> str:
    """
    Renders Markdown text to HTML using Python-Markdown with Pymdown extensions.

    :param md_text: The Markdown text to render.
    :return: HTML-formatted string.
    """
    html = markdown.markdown(
        md_text,
        extensions=[
            "pymdownx.superfences",
            "pymdownx.highlight",
            "extra",
        ],
        extension_configs={
            "pymdownx.highlight": {
                "use_pygments": True,
                "guess_lang": False,
                "linenums": False,
            },
            "pymdownx.superfences": {
                # No special config needed for now
            },
        },
        output_format="html5",
    )
    return html

import re
import json
from typing import Any, Dict, Iterable, Optional, Union

def _strip_explain(sql: str) -> str:
    """
    Retire un préfixe EXPLAIN / EXPLAIN (options) [ANALYZE] s'il est présent.
    Garde la requête d'origine pour l'analyse.
    """
    pattern = r"""
        ^\s*EXPLAIN            # mot-clé
        (?:\s*\( (?: [^()]+ | \([^()]*\) )* \) )?  # options éventuelles, équilibrées
        (?:\s+ANALYZE)?        # ANALYZE optionnel (si pas dans la liste d'options)
        \s+                    # au moins un espace avant la vraie requête
    """
    return re.sub(pattern, "", sql, flags=re.IGNORECASE | re.VERBOSE)

def format_column_statistics(column_statistics):
    if not column_statistics:
        return ""

    if isinstance(column_statistics, str):
        return column_statistics

    lines = []
    for stat in column_statistics:
        lines.append(f"  - {stat}")

    return "\n".join(lines)

def format_fk_index_coverage(fk_index_coverage):
    if not fk_index_coverage:
        return ""

    lines = []
    for fk in fk_index_coverage:
        status = "covered" if fk.get("fk_index_covered") else "missing covering index"
        from_columns = ", ".join(fk.get("from_columns") or [])
        to_columns = ", ".join(fk.get("to_columns") or [])
        lines.append(
            "  - "
            f"{fk.get('from_table')}({from_columns}) -> "
            f"{fk.get('to_table')}({to_columns}) "
            f"[constraint={fk.get('constraint_name')}, fk_index={status}]"
        )

    return "\n".join(lines)

def get_llm_query_for_query_analyze(
    host: str,
    port: int,
    database: str,
    user: str,
    password: str,
    sql_query: str,
    rows: Union[str, Dict[str, Any], Iterable[Dict[str, Any]]],
    *,

    db_config: Optional[Dict[str, Any]] = None,
    table_genius: str,
    column_statistics: Optional[Dict[str, Any]] = None
    ) -> str:
    """
    Generates a robust prompt for PostgreSQL query optimization.
    Automatically integrates server parameters via get_pg_tune_parameter()
    """
    # 1) SQL 
    original_sql = _strip_explain(sql_query)
    
    if table_genius is None:
        tables = get_tables(original_sql)
    else:
        tables = table_genius

    # 2) DDL
    ddl = generate_tables_ddl(host, port, database, user, password, tables)
    ddl_block = f"```sql\n{ddl}\n```" if ddl else "_DDL unavailable_"

    # 3) Server parameters
    effective_version = None
    effective_settings = None
    
    try:
        cfg = db_config 
        running_values, major = get_pg_tune_parameter(cfg)
        
        if effective_settings is None:
            effective_settings = running_values or {}
        if effective_version is None:
            effective_version = str(major)
    except Exception as e:
        print(f"get_pg_tune_parameter failed: {e}")
        pass

    # 4) Readable context
    meta_lines = []
    
    if effective_version:
        meta_lines.append(f"- PostgreSQL version: **{effective_version}**")
    if effective_settings:
        pretty = "\n".join(f"  - {k}: {v}" for k, v in effective_settings.items())
        meta_lines.append("- Server settings (subset):\n" + pretty)
    
    table_stats=fetch_table_stats(db_config, tables) if db_config else None
    if table_stats:
        try:
            stats_pretty = []
            for t, s in table_stats.items():
                parts = []
                for k in ("estimated_rows", "n_live_tup", "n_dead_tup", "last_analyze", "last_vacuum", "last_autovacuum", "last_analyze", "last_autoanalyze"):
                    if k in s and s[k] is not None:
                        parts.append(f"{k}={s[k]}")
                stats_pretty.append(f"  - {t}: " + ", ".join(parts) if parts else f"  - {t}")
            meta_lines.append("- Table stats (subset):\n" + "\n".join(stats_pretty))
        except Exception:
            pass

    fk_index_coverage = fetch_foreign_key_index_coverage(db_config, tables) if db_config else None
    if fk_index_coverage:
        formatted_fk_index_coverage = format_fk_index_coverage(fk_index_coverage)
        if formatted_fk_index_coverage:
            meta_lines.append(
                "- Foreign-key index coverage for involved child tables:\n"
                + formatted_fk_index_coverage
            )

    #plan_section = "\n".join(row['QUERY PLAN'] for row in rows)
    plan_section = "\n".join(
        json.dumps(row['QUERY PLAN'], indent=2)
        for row in rows
    )    

    # 5) Final prompt (identical to the “improved” version, with the context above)
    llm = []
    llm.append(
        "You are a **senior PostgreSQL query optimizer**. "
        "Read *all* sections before answering. Only use the information provided. "
        "If a required piece of info is missing, say **Insufficient information** and list what is missing."
    )
    if meta_lines:
        llm.append("\n**Context**:\n" + "\n".join(meta_lines))
    if column_statistics:
        llm.append("\n- Columns statistics (subset):\n" + format_column_statistics(column_statistics))
        
    llm.append("\n**1) DDL of involved tables**\n" + ddl_block)
    llm.append("\n**2) SQL query (original, without EXPLAIN)**\n```sql\n" + original_sql.strip() + "\n```")
    llm.append(
        "\n**3) EXPLAIN ANALYZE output**\n"
        "in JSON format.\n"
        + "```json\n"
        + plan_section
        + "\n```"
    )
    llm.append(
        """
**Rules (very important):**
- Do **not** recommend indexes that already exist in the DDL. Primary keys are already indexed.
- Do **not** recommend an index on foreign-key columns when the FK index coverage section says `fk_index=covered`.
- If a FK is marked `missing covering index`, recommend an index only when the execution plan or table size/selectivity makes it useful for this query.
- If you recommend an index, include: table, columns (with order), predicate (if partial), opclass (if non-default), and whether `CONCURRENTLY` is advisable.
- Never assume extensions (e.g., `pg_trgm`, `btree_gin`) are available unless visible in the DDL; if needed, say it's a *conditional* recommendation.
- If no meaningful improvement is likely, say **No change required** and explain why.
- Cite specific plan evidence for each recommendation (e.g., misestimation, Hash Join spill, Seq Scan on high-selectivity predicate, Sort method=external).
- You may also propose **query rewrites** (equivalent semantics) to improve plan selection (e.g., pushdown of predicates, aligning ORDER BY with an index), and explain the expected plan change
- Keep all SQL **PostgreSQL-valid** (match the version if provided).
"""
    )
    llm.append(
    """
**Respond in this exact Markdown structure:**

1. **Summary of Findings**
   - 3–6 bullet points. Mention bottlenecks with node names and evidence (rows, loops, time, buffers, spill/WAL if present).

2. **Recommendations (ranked)**
    IMPORTANT FORMATTING RULES:
    - Do NOT use tables, markdown tables, grids, or any tabular layout.
    - Do NOT align content in columns.
    - Use a numbered list only.
    - Each recommendation must be a standalone block of text.

   For each item:
   - *Action:* one line title
   - *SQL (if applicable):* a single fenced block with ready-to-run statements
   - *Impact:* High/Medium/Low
   - *Confidence:* High/Medium/Low
   - *Why:* short justification pointing to DDL/plan evidence

   **If no immediate improvement is found, include at least one _Conditional (Scale-up / What-if)_ recommendation with explicit assumptions.**

3. **Justification & Trade-offs**
   - Why the planner chose the current strategy; what changes your proposal triggers (e.g., join order, index usage, memory).

4. **If information is missing**
   - Bullet list of the minimal extra data needed (e.g., `ANALYZE` freshness, `work_mem`, `n_distinct`, histograms from `pg_stats`).
"""
)
    llm.append("\n**Reminder:** Avoid redundant or unnecessary index recommendations. Verify against the DDL above.")
    return "\n".join(llm)


TABLE_PROMPT_DDL_PLACEHOLDER = "{{DDL}}"
TABLE_PROMPT_GUIDELINES_PLACEHOLDER = "{{GUIDELINES}}"

DEFAULT_TABLE_RFC_PROMPT_TEMPLATE = """
# SQL Table Structure Validation Based on RFC & International Standards (PostgreSQL Compatible)

## **Task**  
You are an expert in **database design**, **SQL optimization**, and **data standards**. Your goal is to **validate the structure of a SQL table (DDL)** based on relevant **RFCs, international standards, and best practices**.  

## **Instructions**  
1. **Analyze the given DDL statement** and verify whether it adheres to **established standards and best practices** in different domains, including:  
   - **Networking & Web** (RFCs for emails, domain names, and addresses)  
   - **Healthcare** (FHIR, HL7)  
   - **E-commerce & Invoicing** (UBL, UN/CEFACT, EDIFACT)  
   - **Finance & Payments** (ISO 20022, IBAN, BIC, SWIFT, PCI-DSS)  
   - **Geolocation** (ISO 3166 for country codes, ISO 6709 for geolocation)  
   - **Personal Data & Identity** (ISO 5218 for gender, ISO 27799 for health privacy, OIDC/SAML for identity management)  
   - **Date & Time** (ISO 8601)  
   - **Languages & Localization** (ISO 639 for language codes, ISO 4217 for currencies)  
   - **Database Best Practices** (Normalization, indexing, constraints)  
2. **Validate column types, sizes, constraints, and indexes**, ensuring compliance (if relevant)with:  
   - **RFC 5322** for **email addresses**  
   - **RFC 6350** for **names and addresses (vCard format)**  
   - **RFC 3696** for **name and domain validation**  
   - **FHIR (HL7 Fast Healthcare Interoperability Resources)** for **medical data**  
   - **UBL (Universal Business Language)** for **invoices and orders**  
   - **ISO 20022** for **financial transactions**  
   - **ISO 3166** for **country codes**  
   - **ISO 5218** for **gender classification**  
   - **ISO 4217** for **currency codes**  
   - **ISO 8601** for **date and time formats**  
   - **E.164** for **phone number formatting**  
3. **Propose improvements**:  
   - Adjust **column data types or sizes** if necessary  
   - Add missing **constraints** (e.g., `NOT NULL`, `UNIQUE`, `CHECK`)  
   - Optimize **indexing strategies** for better performance  
4. **Generate SQL `ALTER TABLE` statements**, ensuring **100% PostgreSQL compatibility**:  
   - **Use PostgreSQL syntax for altering column types** (`ALTER COLUMN ... SET DATA TYPE`)  
   - **Use `ADD CONSTRAINT ... CHECK(...)` for validations**  
   - **Use `CREATE INDEX` to improve search performance**  
5. **Provide justifications** for each recommended change based on relevant standards.  

## **Here is the DDL to analyze**  
```sql
{{DDL}}
```
"""


DEFAULT_TABLE_NAMING_PROMPT_TEMPLATE = """
Please review the following DDL using this SQL Naming Conventions Guide: {{GUIDELINES}}

Produce a single Markdown table with EXACTLY five columns:

1. **Current column name**
2. **Recommended column name** (per the guide)
3. **Reference** (paste the FULL URL to the exact section)
4. **SQL to rename** (PostgreSQL `ALTER TABLE ... RENAME COLUMN ...`)
5. **SQL to describe** (`COMMENT ON COLUMN ... IS ...`)

# Decision rules (STRICT — do not violate):
- **ZERO-CHANGE RULE:** If the recommended name is **identical** to the current name **after normalization** (trim spaces, remove surrounding quotes, and lowercase comparison), then:
  - Put **"—"** in column 4 (no ALTER).
  - Put **"—"** in column 5 unless you truly add/modify a description.
  - Add no other SQL for that column.
- **RENAME ONLY IF NEEDED:** Emit an `ALTER` **only** when the normalized recommended name **differs** from the normalized current name.
- **TABLE NAME ACCURACY:** Use the exact table name(s) found in the DDL; do not invent names.
- **QUOTES:** Preserve quotes in SQL when identifiers are quoted in the DDL.
- **POSTGRES VALIDITY:** All SQL must be valid PostgreSQL.
- **REFERENCES:** The Reference column must be a **direct link** (full URL) to the specific guideline you applied (not just the homepage).
- **NO EXTRA TEXT:** Output only the table. No prose before or after.

Now analyze the following DDL:

```sql
{{DDL}}
```
"""


def get_default_table_rfc_prompt_template() -> str:
    return DEFAULT_TABLE_RFC_PROMPT_TEMPLATE.strip()


def get_default_table_naming_prompt_template() -> str:
    return DEFAULT_TABLE_NAMING_PROMPT_TEMPLATE.strip()


def validate_table_prompt_template(template: str) -> None:
    if TABLE_PROMPT_DDL_PLACEHOLDER not in (template or ""):
        raise ValueError(
            f"The prompt template must contain the {TABLE_PROMPT_DDL_PLACEHOLDER} variable."
        )


def render_table_prompt_template(ddl: str, template: str, guidelines: str = "") -> str:
    validate_table_prompt_template(template)
    return (
        template.replace(TABLE_PROMPT_DDL_PLACEHOLDER, ddl)
        .replace(TABLE_PROMPT_GUIDELINES_PLACEHOLDER, guidelines or "")
    )


def get_configured_table_prompt_template(config_key: str, default_template: str) -> str:
    template = get_config_value(config_key, default_template)
    if not template or not template.strip():
        return default_template
    return template


def analyze_table_format(ddl: str) -> str:
    template = get_configured_table_prompt_template(
        "LLM_TABLE_RFC_PROMPT_TEMPLATE",
        get_default_table_rfc_prompt_template(),
    )
    return render_table_prompt_template(ddl=ddl, template=template)


def analyze_with_sql_quide(ddl: str, guidelines: str) -> str:
    template = get_configured_table_prompt_template(
        "LLM_TABLE_NAMING_PROMPT_TEMPLATE",
        get_default_table_naming_prompt_template(),
    )
    return render_table_prompt_template(
        ddl=ddl,
        template=template,
        guidelines=guidelines,
    )
