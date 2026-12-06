#!/usr/bin/env bash
set -eu

if [ -n "${AIRFLOW_FERNET_KEY:-}" ]; then
    export AIRFLOW__CORE__FERNET_KEY="${AIRFLOW_FERNET_KEY}"
else
    key_file=/opt/airflow/secrets/fernet.key
    if [ ! -s "$key_file" ]; then
        umask 077
        python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())" > "$key_file"
    fi
    export AIRFLOW__CORE__FERNET_KEY="$(cat "$key_file")"
fi

exec "$@"
