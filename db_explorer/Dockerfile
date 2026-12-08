FROM python:3.13.13-slim@sha256:aa938a849bcb82dce8f49480f056ab82bf5c1c3ebc294f0430f37b6820e7f286 AS runtime

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN install -d -m 0700 -o 10001 -g 10001 /ingress /egress /var/lib/db-explorer \
    && mkdir -p /tls /config /mail-secrets \
    && touch /tls/tls.crt /tls/tls.key /config/install.json /config/pins.json
COPY db_explorer/network/deploy.py db_explorer/network/policy.py db_explorer/network/user_egress.py /app/network/

FROM runtime AS gateway
USER 10001:10001

FROM runtime AS explorer
ENV PYTHONPATH=/app/src
RUN python -m pip install --no-cache-dir --only-binary=:all: 'psycopg[binary]==3.3.9' 'PyYAML==6.0.4' 'cryptography==51.0.1' 'pyiceberg[pyarrow,sql-sqlite]==0.12.0'
COPY src/db_explorer/ /app/src/db_explorer/
COPY src/read_sql_tokens.py /app/src/read_sql_tokens.py
COPY src/generalization/cli.py /app/src/generalization/cli.py
COPY src/generalization/b5_build_sql_evidence.py src/generalization/b5_batch_runtime_config.json /app/src/generalization/
COPY src/nl_mart/sql_allowlist.py /app/src/nl_mart/sql_allowlist.py
COPY db_explorer/web/ /app/db_explorer/web/

USER 10001:10001
CMD ["python", "-m", "network.deploy", "app"]
