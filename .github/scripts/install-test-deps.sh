#!/usr/bin/env bash
set -euo pipefail

python_version="${1:?python version required}"
axis="${2:-}"

# gevent's PyPy exclusion is declared in pyproject.toml via environment markers.
extras="gevent"
case "${python_version}" in
  3.10|3.11|3.12)
    extras="${extras},eventlet"
    ;;
esac

if [ "${axis}" = "sasl_digest" ] || [ "${axis}" = "sasl_gssapi" ]; then
  extras="${extras},sasl"
fi

pip install -e ".[${extras}]" --group test

if [ "${axis}" = "sasl_gssapi" ]; then
  pip install kerberos
fi
