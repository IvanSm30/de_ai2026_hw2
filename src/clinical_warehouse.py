import os
from contextlib import contextmanager

import psycopg2
from psycopg2 import sql
from psycopg2.extras import Json, execute_values

from clinical_transform import flatten_study


@contextmanager
def warehouse_cursor():
    connection = psycopg2.connect(
        host=os.environ["WAREHOUSE_HOST"],
        user=os.environ["WAREHOUSE_USER"],
        password=os.environ["WAREHOUSE_PASSWORD"],
        dbname=os.environ["WAREHOUSE_DB"],
        connect_timeout=10,
    )
    try:
        with connection, connection.cursor() as cursor:
            yield cursor
    finally:
        connection.close()


def read_batch(source, batch_id):
    with warehouse_cursor() as cursor:
        cursor.execute(
            "SELECT snapshot_at, studies FROM raw.study_batches WHERE source = %s AND batch_id = %s",
            (source, batch_id),
        )
        return cursor.fetchone()


def save_batch(source, batch_id, snapshot_at, studies):
    with warehouse_cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO raw.study_batches (source, batch_id, snapshot_at, studies)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (source, batch_id) DO NOTHING
            RETURNING batch_id
            """,
            (source, batch_id, snapshot_at, Json(studies)),
        )
        return cursor.fetchone() is not None


def upsert_studies(cursor, rows):
    if not rows:
        return 0

    columns = list(rows[0])
    fields = [name for name in columns if name not in {"source", "nct_id"}]
    query = sql.SQL("""
        INSERT INTO ods.studies AS existing ({columns}) VALUES %s
        ON CONFLICT (source, nct_id) DO UPDATE SET ({fields}) = ({incoming})
        WHERE ({stored}) IS DISTINCT FROM ({incoming})
        RETURNING 1
    """).format(
        columns=sql.SQL(", ").join(map(sql.Identifier, columns)),
        fields=sql.SQL(", ").join(map(sql.Identifier, fields)),
        stored=sql.SQL(", ").join(sql.Identifier("existing", name) for name in fields),
        incoming=sql.SQL(", ").join(sql.Identifier("excluded", name) for name in fields),
    )
    values = [tuple(row[name] for name in columns) for row in rows]
    return len(execute_values(cursor, query, values, page_size=500, fetch=True))


def apply_snapshot(source, batch_id, snapshot_at, studies):
    with warehouse_cursor() as cursor:
        cursor.execute(
            "SELECT batch_id FROM ods.load_state WHERE source = %s FOR UPDATE",
            (source,),
        )
        (last_batch_id,) = cursor.fetchone()
        if last_batch_id is not None:
            cursor.execute(
                "SELECT snapshot_at FROM raw.study_batches WHERE source = %s AND batch_id = %s",
                (source, last_batch_id),
            )
            (last_snapshot_at,) = cursor.fetchone()
            if snapshot_at <= last_snapshot_at:
                return None

        rows = [{"source": source, **flatten_study(study)} for study in studies]
        written = upsert_studies(cursor, rows)
        cursor.execute(
            "DELETE FROM ods.studies WHERE source = %s AND NOT (nct_id = ANY(%s::text[]))",
            (source, [row["nct_id"] for row in rows]),
        )
        deleted = cursor.rowcount
        cursor.execute("UPDATE ods.load_state SET batch_id = %s WHERE source = %s", (batch_id, source))
        return written, deleted
