# source run_env.sh  -> prepara Java y PYTHONPATH para ejecutar en local
export JAVA_HOME="${JAVA_HOME:-$(dirname $(dirname $(readlink -f $(which java 2>/dev/null || echo /usr/bin/java))))}"
export PYTHONPATH="$(pwd)"
export PYSPARK_PYTHON=python3
