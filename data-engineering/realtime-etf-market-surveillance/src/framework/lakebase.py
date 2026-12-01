"""Lakebase connection: OAuth token from the Databricks SDK, refreshed before its 1 h expiry; reconnect on errors.
The identity is whoever runs the code (pipeline owner or job run-as)."""
import time

import psycopg
from psycopg.rows import dict_row

REFRESH_S = 30 * 60


class Lakebase:
    def __init__(self, endpoint: str, database: str, app_name: str):
        self.endpoint, self.database, self.app_name = endpoint, database, app_name
        self._conn, self._at = None, 0.0
        self._w = self._host = self._user = None

    def _connect(self):
        from databricks.sdk import WorkspaceClient
        if self._w is None:
            self._w = WorkspaceClient()
            self._host = self._w.postgres.get_endpoint(name=self.endpoint).status.hosts.host
            self._user = self._w.current_user.me().user_name
        token = self._w.postgres.generate_database_credential(endpoint=self.endpoint).token
        conn = psycopg.connect(host=self._host, dbname=self.database, user=self._user, password=token,
                               sslmode="require", connect_timeout=10, application_name=self.app_name,
                               row_factory=dict_row)
        with conn.cursor() as cur:
            cur.execute("SET TIME ZONE 'UTC'")
        conn.commit()
        return conn

    def conn(self):
        c = self._conn
        if c is None or c.closed or c.broken or time.time() - self._at > REFRESH_S:
            if c is not None and not c.closed:
                try:
                    c.close()
                except Exception:  # noqa: BLE001
                    pass
            self._conn, self._at = self._connect(), time.time()
        return self._conn

    def reset(self):
        """Drop the connection after an error so the retried batch reconnects."""
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001
                pass
        self._conn = None
