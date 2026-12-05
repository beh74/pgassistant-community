"""Read the statistics PostgreSQL exposes for an individual relation."""

from psycopg2.extras import RealDictCursor


COLUMN_DESCRIPTIONS = {
    "relid": "Object ID (OID) of the table.",
    "schemaname": "Schema containing the table.",
    "relname": "Name of the table.",
    "seq_scan": "Sequential scans started on this table.",
    "last_seq_scan": "Time of the latest sequential scan, based on transaction end time.",
    "seq_tup_read": "Live rows read by sequential scans.",
    "idx_scan": "Index scans started on this table.",
    "last_idx_scan": "Time of the latest index scan, based on transaction end time.",
    "idx_tup_fetch": "Live rows fetched through indexes.",
    "n_tup_ins": "Rows inserted.",
    "n_tup_upd": "Rows updated, including HOT updates.",
    "n_tup_del": "Rows deleted.",
    "n_tup_hot_upd": "Rows updated without adding new index entries.",
    "n_tup_newpage_upd": "Updates that placed the new row version on a different heap page.",
    "n_live_tup": "Estimated number of live rows.",
    "n_dead_tup": "Estimated number of dead rows.",
    "n_mod_since_analyze": "Estimated rows modified since the last ANALYZE.",
    "n_ins_since_vacuum": "Estimated rows inserted since the last vacuum, excluding VACUUM FULL.",
    "last_vacuum": "Time of the last manual vacuum, excluding VACUUM FULL.",
    "last_autovacuum": "Time of the last automatic vacuum.",
    "last_analyze": "Time of the last manual ANALYZE.",
    "last_autoanalyze": "Time of the last automatic ANALYZE.",
    "vacuum_count": "Manual vacuum runs, excluding VACUUM FULL.",
    "autovacuum_count": "Automatic vacuum runs.",
    "analyze_count": "Manual ANALYZE runs.",
    "autoanalyze_count": "Automatic ANALYZE runs.",
    "total_vacuum_time": "Total manual vacuum time in milliseconds, excluding VACUUM FULL.",
    "total_autovacuum_time": "Total automatic vacuum time in milliseconds.",
    "total_analyze_time": "Total manual ANALYZE time in milliseconds.",
    "total_autoanalyze_time": "Total automatic ANALYZE time in milliseconds.",
}


def load_table_statistics(conn, schema_name, table_name):
    with conn.cursor(cursor_factory=RealDictCursor) as cursor:
        cursor.execute(
            """
            SELECT *
            FROM pg_catalog.pg_stat_all_tables
            WHERE schemaname = %s AND relname = %s
            """,
            (schema_name, table_name),
        )
        row = cursor.fetchone()

    if row is None:
        return []

    return [
        {
            "column": column,
            "value": str(value) if value is not None else None,
            "comment": COLUMN_DESCRIPTIONS.get(column, "See the PostgreSQL documentation for this field."),
        }
        for column, value in row.items()
    ]
