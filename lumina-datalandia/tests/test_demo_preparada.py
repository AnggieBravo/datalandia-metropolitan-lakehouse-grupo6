"""Regression: the producer can replay prepared data without the monthly SILVER."""
import os
import subprocess
import sys
from pathlib import Path

import duckdb


def test_productor_usa_extracto_sin_silver(tmp_path):
    prep = tmp_path / 'prep'
    prep.mkdir()
    dest = prep / 'solicitudes_punta.parquet'
    duckdb.connect().execute("""COPY (
        SELECT TIMESTAMP '2024-01-10 17:00:00' AS solicitud_ts,
               1 AS pu_zona_id, 2 AS do_zona_id, CAST(2.5 AS DOUBLE) AS distancia_km,
               false AS accesible_solicitado, false AS compartido_solicitado
        UNION ALL
        SELECT TIMESTAMP '2024-01-10 17:01:00',1,2,CAST(3.5 AS DOUBLE),true,false
    ) TO ? (FORMAT PARQUET)""", [str(dest)])
    repo = Path(__file__).resolve().parents[1]
    result = subprocess.run(
        [sys.executable, str(repo/'src/streaming/producer_replay.py'), '--pausa', '0'],
        cwd=repo, env={**os.environ, 'LUMINA_DATA':str(tmp_path), 'PYTHONPATH':str(repo)},
        capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stderr
    files = sorted((tmp_path/'landing/solicitudes').glob('*.json'))
    assert len(files)==2
    import json
    events=[json.loads(line) for file in files for line in file.read_text().splitlines()]
    assert [event['km_estimado'] for event in events]==[2.5,3.5]
    assert [event['accesible'] for event in events]==[False,True]
