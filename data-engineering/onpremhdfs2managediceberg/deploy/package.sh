#!/usr/bin/env bash
# Build the pinned artifacts for one tag (design §5.1, VER-05):
#   dist/h2mi-<version>-py3-none-any.whl
#   dist/h2mi_env.tar.gz      conda-pack for the executors (spark-submit --archives h2mi_env.tar.gz#env)
#   dist/h2mi_env.lock.txt    the exact versions packed (reproducibility; feed it back with CONSTRAINTS=...)
#   dist/h2mi_driver.py       the spark-submit entry point
# The same environment, unpacked on the edge node, is the driver's (runtime.driver_python).
#
#   deploy/package.sh [python-version]          CONSTRAINTS=<lock file> to rebuild an earlier tag exactly
#
# Run it on Linux x86_64 like the cluster: packages with native code (pydantic-core) are platform-specific
# (ALLOW_PLATFORM=1 to override for a dry build). pyspark is NOT packed: it comes from SPARK_HOME on the cluster.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
PY="${1:-3.11}"
if [[ "$(uname -s)-$(uname -m)" != "Linux-x86_64" && "${ALLOW_PLATFORM:-0}" != "1" ]]; then
  echo "package.sh: build on Linux x86_64 (the cluster's platform), got $(uname -s)-$(uname -m)" >&2
  exit 2
fi
python -m build --wheel --outdir dist
WHEEL="$(ls -t dist/h2mi-*.whl | head -1)"
ENV_DIR="$(mktemp -d)/h2mi_env"
conda create -y -p "$ENV_DIR" "python=${PY}" pip >/dev/null
if [[ -n "${CONSTRAINTS:-}" ]]; then
  "$ENV_DIR/bin/pip" install -c "$CONSTRAINTS" "${WHEEL}[aws]"
else
  "$ENV_DIR/bin/pip" install "${WHEEL}[aws]"
fi
"$ENV_DIR/bin/pip" freeze --exclude h2mi > dist/h2mi_env.lock.txt
if "$ENV_DIR/bin/python" -c "import pyspark" 2>/dev/null; then
  echo "package.sh: pyspark must not be in the environment (it comes from SPARK_HOME)" >&2
  exit 3
fi
conda pack -p "$ENV_DIR" -o dist/h2mi_env.tar.gz --force
"$ENV_DIR/bin/python" -c "from h2mi.deploy import DRIVER_SOURCE; open('dist/h2mi_driver.py', 'w').write(DRIVER_SOURCE)"
echo "built: $WHEEL dist/h2mi_env.tar.gz dist/h2mi_env.lock.txt dist/h2mi_driver.py"
