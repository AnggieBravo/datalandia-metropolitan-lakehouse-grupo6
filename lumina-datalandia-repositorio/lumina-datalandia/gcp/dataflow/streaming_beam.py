"""Equivalente en GCP del job local de streaming: Pub/Sub -> Dataflow (Apache Beam) -> BigQuery + Bigtable.

Plantilla NO ejecutada en un proyecto real (requiere credenciales GCP). La logica es la misma que
src/streaming/stream_realtime.py: validar, enmascarar, cruzar con dim_zona, ventanas de 1 min, DLQ.

  python gcp/dataflow/streaming_beam.py --runner DataflowRunner --project P --region us-central1 \
      --temp_location gs://P-lumina-datalandia-bronze/tmp --streaming --enable_streaming_engine \
      --autoscaling_algorithm THROUGHPUT_BASED --max_num_workers 40
"""
import hashlib
import json
import os

import apache_beam as beam
from apache_beam.io.gcp.bigtableio import WriteToBigTable
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.transforms import window
from google.cloud.bigtable import row as bt_row

SALT = os.environ.get("LUMINA_PII_SALT", "")  # desde Secret Manager


class Validar(beam.DoFn):
    def process(self, msg, zonas):
        try:
            e = json.loads(msg.decode("utf-8"))
            if not e.get("event_ts"):
                raise ValueError("sin_fecha_evento")
            if e.get("pu_zona_id") not in zonas:
                raise ValueError("zona_desconocida")
            e["condado_id"], e["condado"] = zonas[e["pu_zona_id"]]
            e["rider_token"] = hashlib.sha256((SALT + e.pop("rider_id", "")).encode()).hexdigest()
            e["telefono_mask"] = "*** **** " + e.pop("telefono", "")[-4:]
            yield e
        except Exception as ex:  # nunca se detiene el flujo: el mensaje va a la cola de muertos
            yield beam.pvalue.TaggedOutput("dlq", json.dumps({"motivo": str(ex), "crudo": msg.decode("utf-8", "replace")}).encode())


def a_fila_bigtable(kv, win=beam.DoFn.WindowParam):
    condado_id, n = kv
    r = bt_row.DirectRow(row_key=f"{condado_id:02d}#{win.start.to_utc_datetime():%Y%m%d%H%M}".encode())
    r.set_cell("m", b"solicitudes", str(n).encode())
    return r


def run():
    opts = PipelineOptions(streaming=True, save_main_session=True)
    project = opts.get_all_options()["project"]
    with beam.Pipeline(options=opts) as p:
        zonas = beam.pvalue.AsDict(
            p | "dim_zona" >> beam.io.ReadFromBigQuery(query="SELECT zona_id, condado_id, condado FROM lumina_gold.dim_zona", use_standard_sql=True)
              | beam.Map(lambda r: (r["zona_id"], (r["condado_id"], r["condado"]))))
        ev = (p | "Pub/Sub" >> beam.io.ReadFromPubSub(subscription=f"projects/{project}/subscriptions/lumina-solicitudes-dataflow",
                                                      timestamp_attribute="event_ts")
                | "Validar + enmascarar" >> beam.ParDo(Validar(), zonas).with_outputs("dlq", main="ok"))
        ev.dlq | "DLQ" >> beam.io.WriteToPubSub(topic=f"projects/{project}/topics/lumina-dlq")
        ev.ok | "Historico" >> beam.io.WriteToBigQuery("lumina_silver.solicitudes_stream",
                                                       method=beam.io.WriteToBigQuery.Method.STORAGE_WRITE_API,
                                                       create_disposition="CREATE_NEVER")
        (ev.ok | "Ventana 1 min" >> beam.WindowInto(window.FixedWindows(60), allowed_lateness=300,
                                                    trigger=beam.trigger.AfterWatermark(early=beam.trigger.AfterProcessingTime(10)),
                                                    accumulation_mode=beam.trigger.AccumulationMode.ACCUMULATING)
               | beam.Map(lambda e: (e["condado_id"], 1)) | beam.CombinePerKey(sum)
               | beam.Map(a_fila_bigtable)
               | "Servicio" >> WriteToBigTable(project_id=project, instance_id="lumina-rt", table_id="rt_demanda_condado"))


if __name__ == "__main__":
    run()
