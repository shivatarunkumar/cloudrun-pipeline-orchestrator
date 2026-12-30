locals {
  apis = [
    "artifactregistry", "bigquery", "cloudbuild", "cloudscheduler", "iam", "pubsub", "run", "storage",
  ]
  image_base = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.images.repository_id}"
  jobs       = toset(["raw", "staging", "curation"])
}

resource "google_project_service" "apis" {
  for_each           = toset(local.apis)
  service            = "${each.value}.googleapis.com"
  disable_on_destroy = false # other workloads in the project may use them
}

# ---- Images ----

resource "google_artifact_registry_repository" "images" {
  repository_id = "pipeline-orchestrator"
  location      = var.region
  format        = "DOCKER"
  depends_on    = [google_project_service.apis]
}

resource "google_storage_bucket" "build" {
  name                        = "${var.project_id}-pipeline-build"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true
  depends_on                  = [google_project_service.apis]
}

# ---- Buckets ----

resource "google_storage_bucket" "landing" {
  name                        = "${var.project_id}-pipeline-landing"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true
}

resource "google_storage_bucket" "state" {
  name                        = "${var.project_id}-pipeline-state"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true
}

# ---- Cloud Run ----

resource "google_cloud_run_v2_service" "orchestrator" {
  name                = "orchestrator"
  location            = var.region
  deletion_protection = false

  template {
    service_account = google_service_account.orchestrator.email
    timeout         = "60s"
    scaling {
      max_instance_count = 5
    }
    containers {
      image = "${local.image_base}/orchestrator-service:${var.image_tag}"
      dynamic "env" {
        for_each = {
          PROJECT_ID     = var.project_id
          REGION         = var.region
          LANDING_BUCKET = google_storage_bucket.landing.name
          STATE_BUCKET   = google_storage_bucket.state.name
          JOB_RUNS_TABLE = "pipeline_ops.job_runs"
        }
        content {
          name  = env.key
          value = env.value
        }
      }
    }
  }

  depends_on = [
    google_bigquery_table.tables,
    google_bigquery_dataset_iam_member.orchestrator_ops,
    google_project_iam_member.orchestrator_bigquery,
    google_storage_bucket_iam_member.orchestrator_state,
  ]
}

resource "google_cloud_run_v2_job" "jobs" {
  for_each            = local.jobs
  name                = "${each.value}-job"
  location            = var.region
  deletion_protection = false

  template {
    template {
      service_account = google_service_account.jobs[each.value].email
      max_retries     = 0 # the orchestrator owns retries
      timeout         = "3600s"
      containers {
        image = "${local.image_base}/${each.value}-job:${var.image_tag}"
        dynamic "env" {
          for_each = {
            PROJECT_ID       = var.project_id
            BQ_LOCATION      = var.region
            LANDING_BUCKET   = google_storage_bucket.landing.name
            JOB_STATUS_TOPIC = google_pubsub_topic.main["job-status"].name
            EVENTS_TOPIC     = google_pubsub_topic.main["pipeline-events"].name
            FAULT_INJECTION  = tostring(var.enable_fault_injection)
          }
          content {
            name  = env.key
            value = env.value
          }
        }
      }
    }
  }
}

# ---- Safety net for jobs that die silently ----

resource "google_cloud_scheduler_job" "reconcile" {
  name             = "pipeline-reconcile"
  region           = var.region
  schedule         = "*/5 * * * *"
  attempt_deadline = "60s"

  http_target {
    http_method = "POST"
    uri         = "${google_cloud_run_v2_service.orchestrator.uri}/reconcile"
    oidc_token {
      service_account_email = google_service_account.invoker.email
      audience              = google_cloud_run_v2_service.orchestrator.uri
    }
  }

  depends_on = [google_cloud_run_v2_service_iam_member.invoker]
}
