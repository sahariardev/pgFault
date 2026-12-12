#!/bin/sh
# Generate a pgfault.yaml for the container when one was not mounted, then
# exec the proxy so signals reach it directly.
#
# A mounted config wins:
#   -v "$PWD/pgfault.yaml:/etc/pgfault/pgfault.yaml:ro"
# otherwise these environment variables drive a generated one:
#   PGFAULT_BACKEND, PGFAULT_FRONTEND, PGFAULT_CONTROL_BIND,
#   PGFAULT_BACKEND_TLS_MODE, PGFAULT_API_TOKEN, PGFAULT_USERS_FILE,
#   PGFAULT_USER, PGFAULT_PASSWORD
set -eu

DATA_DIR="${PGFAULT_DATA_DIR:-/var/lib/pgfault}"
mkdir -p "$DATA_DIR"

if [ "${1:-proxy}" != "proxy" ]; then
    exec pgfault "$@"
fi

if [ -n "${PGFAULT_CONFIG:-}" ]; then
    config="$PGFAULT_CONFIG"
elif [ -f /etc/pgfault/pgfault.yaml ]; then
    config=/etc/pgfault/pgfault.yaml
else
    config="$DATA_DIR/pgfault.yaml"
fi

# An explicitly configured path is used as-is. The generated config is only
# written when the file does not exist, so restarting the container does not
# clobber a hand-edited config in the data volume.
if [ ! -f "$config" ] && [ "$config" = "$DATA_DIR/pgfault.yaml" ]; then
    if [ -z "${PGFAULT_API_TOKEN:-}" ]; then
        echo "pgfault: set PGFAULT_API_TOKEN when the control plane binds to 0.0.0.0" >&2
        echo "pgfault: or mount a config at /etc/pgfault/pgfault.yaml" >&2
        exit 1
    fi

    if [ -n "${PGFAULT_USERS_FILE:-}" ]; then
        users="$PGFAULT_USERS_FILE"
    elif [ -f /etc/pgfault/users.yaml ]; then
        users=/etc/pgfault/users.yaml
    else
        users="$DATA_DIR/users.yaml"
    fi

    if [ ! -f "$users" ]; then
        if [ -z "${PGFAULT_USER:-}" ] || [ -z "${PGFAULT_PASSWORD:-}" ]; then
            echo "pgfault: no credentials found" >&2
            echo "pgfault: set PGFAULT_USER and PGFAULT_PASSWORD, or mount users.yaml at /etc/pgfault/users.yaml" >&2
            exit 1
        fi

        # Keep the plaintext in the 0600 users file: the proxy needs it to
        # answer a SCRAM challenge from the backend. Single-quoted YAML only
        # needs `'` escaped (as `''`); backslashes and quotes stay literal.
        user_yaml=$(printf '%s' "$PGFAULT_USER" | sed "s/'/''/g")
        password_yaml=$(printf '%s' "$PGFAULT_PASSWORD" | sed "s/'/''/g")
        printf "users:\n  - name: '%s'\n    password: '%s'\n" \
            "$user_yaml" "$password_yaml" > "$users"
        chmod 0600 "$users"
    fi

    cat > "$config" <<EOF
listen:
  frontend: "${PGFAULT_FRONTEND:-0.0.0.0:6432}"
backend:
  address: "${PGFAULT_BACKEND:-postgres:5432}"
  tls:
    mode: "${PGFAULT_BACKEND_TLS_MODE:-prefer}"
control:
  bind: "${PGFAULT_CONTROL_BIND:-0.0.0.0:6433}"
  token_env: "PGFAULT_API_TOKEN"
limits:
  capture_query_text: ${PGFAULT_CAPTURE_QUERY_TEXT:-true}
credentials:
  source: file
  file: "$users"
EOF
fi

if [ ! -f "$config" ]; then
    echo "pgfault: config not found at $config" >&2
    exit 1
fi

exec pgfault proxy --config "$config"
