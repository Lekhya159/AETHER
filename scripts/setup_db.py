"""Creates the roles, shard databases, tables and grants. Safe to run again."""

import asyncio
import re
import sys
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import asyncpg

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from scripts import envfile  # noqa: E402

IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]*$")

# Each index matches a filter followed by the pagination order.
SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    event_id      uuid PRIMARY KEY,
    partition_key text        NOT NULL,
    vpartition    smallint    NOT NULL,
    event_type    text        NOT NULL,
    source        text        NOT NULL,
    occurred_at   timestamptz NOT NULL,
    ingested_at   timestamptz NOT NULL,
    processed_at  timestamptz NOT NULL DEFAULT now(),
    payload       jsonb       NOT NULL
);
CREATE INDEX IF NOT EXISTS events_time_idx ON events (occurred_at DESC, event_id DESC);
CREATE INDEX IF NOT EXISTS events_type_time_idx ON events (event_type, occurred_at DESC, event_id DESC);
CREATE INDEX IF NOT EXISTS events_key_time_idx ON events (partition_key, occurred_at DESC, event_id DESC);
CREATE INDEX IF NOT EXISTS events_source_time_idx ON events (source, occurred_at DESC, event_id DESC);
GRANT USAGE ON SCHEMA public TO {writer}, {reader};
GRANT SELECT, INSERT ON events TO {writer};
GRANT SELECT ON events TO {reader};
"""


def parts(dsn: str) -> tuple[str, str, str]:
    url = urlsplit(dsn)
    user, password, database = url.username, url.password, url.path.lstrip("/")
    if not (user and password and IDENTIFIER.match(user) and IDENTIFIER.match(database)
            and password.replace("-", "").isalnum()):
        raise SystemExit("shard DSNs need a lowercase user and database and a letters/digits password")
    return user, password, database


async def main() -> None:
    config = envfile.load()
    admin_dsn = config["POSTGRES_ADMIN_DSN"]
    writers = config["WRITER_SHARD_DSNS"].split(",")
    writer, reader = parts(writers[0]), parts(config["READER_SHARD_DSNS"].split(",")[0])
    admin = await asyncpg.connect(admin_dsn)
    try:
        for user, password, _ in (writer, reader):
            exists = await admin.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", user)
            # Identifiers and password are validated above; DDL cannot take parameters.
            await admin.execute(f"{'ALTER' if exists else 'CREATE'} ROLE {user} LOGIN PASSWORD '{password}'")
        for dsn in writers:
            database = parts(dsn)[2]
            if not await admin.fetchval("SELECT 1 FROM pg_database WHERE datname = $1", database):
                await admin.execute(f"CREATE DATABASE {database}")
            shard = await asyncpg.connect(urlunsplit(urlsplit(admin_dsn)._replace(path="/" + database)))
            try:
                await shard.execute(SCHEMA.format(writer=writer[0], reader=reader[0]))
            finally:
                await shard.close()
            print(f"ready: {database}")
    finally:
        await admin.close()


if __name__ == "__main__":
    asyncio.run(main())
