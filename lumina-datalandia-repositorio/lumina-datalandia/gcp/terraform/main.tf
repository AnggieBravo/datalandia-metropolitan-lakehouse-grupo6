# Infraestructura base de Lumina en GCP (plantilla: no se ha aplicado en un proyecto real).
#   terraform init && terraform apply -var project_id=MI_PROYECTO
terraform {
  required_providers { google = { source = "hashicorp/google", version = "~> 6.0" } }
}
variable "project_id" { type = string }
variable "region"     { default = "us-central1" }
variable "region_dr"  { default = "us-east1" }
variable "metro"      { default = "datalandia" } # una instancia por region metropolitana
provider "google" { project = var.project_id, region = var.region }

locals { capas = ["bronze", "silver", "gold"] }

# --- Data Lake: un bucket por capa, doble region para DR, ciclo de vida para abaratar el historico
resource "google_storage_bucket" "lake" {
  for_each                    = toset(local.capas)
  name                        = "${var.project_id}-lumina-${var.metro}-${each.key}"
  location                    = "NAM4" # dual-region Iowa + Carolina del Sur
  uniform_bucket_level_access = true
  versioning { enabled = true }
  lifecycle_rule {
    condition { age = 90 }
    action { type = "SetStorageClass", storage_class = "NEARLINE" }
  }
  lifecycle_rule {
    condition { age = 365 }
    action { type = "SetStorageClass", storage_class = "COLDLINE" }
  }
}

# --- Ingesta streaming: un topico por tipo de evento + cola de mensajes muertos
resource "google_pubsub_topic" "eventos" {
  for_each                   = toset(["solicitudes", "gps-vehiculos", "telemetria-oart", "pagos"])
  name                       = "lumina-${each.key}"
  message_retention_duration = "604800s" # 7 dias: permite reprocesar tras un incidente
}
resource "google_pubsub_topic" "dlq" { name = "lumina-dlq" }
resource "google_pubsub_subscription" "dataflow" {
  for_each                   = google_pubsub_topic.eventos
  name                       = "${each.value.name}-dataflow"
  topic                      = each.value.id
  ack_deadline_seconds       = 60
  enable_exactly_once_delivery = true
  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.dlq.id
    max_delivery_attempts = 5
  }
}

# --- Data Warehouse
resource "google_bigquery_dataset" "ds" {
  for_each   = toset(["lumina_silver", "lumina_gold", "lumina_gobierno"])
  dataset_id = each.key
  location   = "US" # multirregion
}

# --- Servicio de baja latencia para el despacho en tiempo real
resource "google_bigtable_instance" "rt" {
  name = "lumina-rt"
  cluster {
    cluster_id   = "rt-a"
    zone         = "${var.region}-a"
    storage_type = "SSD"
    autoscaling_config { min_nodes = 1, max_nodes = 6, cpu_target = 60 }
  }
  cluster { # replica en otra region: conmutacion automatica
    cluster_id   = "rt-dr"
    zone         = "${var.region_dr}-b"
    storage_type = "SSD"
    autoscaling_config { min_nodes = 1, max_nodes = 6, cpu_target = 60 }
  }
}
resource "google_bigtable_table" "demanda" {
  name          = "rt_demanda_condado"
  instance_name = google_bigtable_instance.rt.name
  column_family { family = "m" }
}

# --- API de exposicion
resource "google_cloud_run_v2_service" "api" {
  name     = "lumina-api"
  location = var.region
  template {
    scaling { min_instance_count = 1, max_instance_count = 50 }
    containers {
      image = "${var.region}-docker.pkg.dev/${var.project_id}/lumina/api:latest"
      env { name = "LUMINA_API_KEY", value_source { secret_key_ref { secret = "lumina-api-key", version = "latest" } } }
    }
  }
}

# --- Cuentas de servicio con minimo privilegio
resource "google_service_account" "pipelines" { account_id = "lumina-pipelines" }
resource "google_project_iam_member" "roles" {
  for_each = toset(["roles/dataflow.worker", "roles/bigquery.dataEditor", "roles/pubsub.subscriber",
                    "roles/storage.objectAdmin", "roles/bigtable.user", "roles/dataproc.worker"])
  project  = var.project_id
  role     = each.key
  member   = "serviceAccount:${google_service_account.pipelines.email}"
}
