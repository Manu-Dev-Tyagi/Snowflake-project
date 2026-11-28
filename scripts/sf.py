"""Shared Snowflake connection helper (credentials come from environment variables)."""
import os
import sys

import snowflake.connector


def connect(role=None, database=None):
    missing = [k for k in ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER") if not os.getenv(k)]
    if missing:
        sys.exit(f"Missing environment variables: {', '.join(missing)} (see .env.example)")
    params = dict(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        client_session_keep_alive=True,
    )
    if os.getenv("SNOWFLAKE_AUTHENTICATOR"):
        params["authenticator"] = os.environ["SNOWFLAKE_AUTHENTICATOR"]
    else:
        if not os.getenv("SNOWFLAKE_PASSWORD"):
            sys.exit("Set SNOWFLAKE_PASSWORD or SNOWFLAKE_AUTHENTICATOR=externalbrowser")
        params["password"] = os.environ["SNOWFLAKE_PASSWORD"]
    if role:
        params["role"] = role
    if database:
        params["database"] = database
    return snowflake.connector.connect(**params)
