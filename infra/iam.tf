# One service account per component, with the least access that works.

resource "google_service_account" "orchestrator" {
  account_id   = "pipeline-orchestrator"
  display_name = "Pipeline orchestrator"
}

resource "google_service_account" "jobs" {
  for_each     = local.jobs
  account_id   = "pipeline-${each.value}-job"
  display_name = "Pipeline ${each.value} job"
}

resource "google_service_account" "invoker" {
  account_id   = "pipeline-invoker"
  display_name = "Pub/Sub push and Scheduler: calls the orchestrator"
}

resource "google_service_account" "build" {
  account_id   = "pipeline-build"
  display_name = "Builds the pipeline images"
  depends_on   = [google_project_service.apis]
}

# ---- Image builds ----

resource "google_storage_bucket_iam_member" "build_source" {
  bucket = google_storage_bucket.build.name
  role   = "roles/storage.objectViewer"
  member = google_service_account.build.member
}

resource "google_artifact_registry_repository_iam_member" "build_push" {
  repository = google_artifact_registry_repository.images.name
  location   = var.region
  role       = "roles/artifactregistry.writer"
  member     = google_service_account.build.member
}

resource "google_project_iam_member" "build_logs" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = google_service_account.build.member
}

# ---- Orchestrator ----

resource "google_cloud_run_v2_job_iam_member" "orchestrator_run" {
  for_each = local.jobs
  name     = google_cloud_run_v2_job.jobs[each.value].name
  location = var.region
  role     = "roles/run.jobsExecutorWithOverrides"
  member   = google_service_account.orchestrator.member
}

resource "google_cloud_run_v2_job_iam_member" "orchestrator_view" {
  for_each = local.jobs
  name     = google_cloud_run_v2_job.jobs[each.value].name
  location = var.region
  role     = "roles/run.viewer"
  member   = google_service_account.orchestrator.member
}

resource "google_storage_bucket_iam_member" "orchestrator_state" {
  bucket = google_storage_bucket.state.name
  role   = "roles/storage.objectUser"
  member = google_service_account.orchestrator.member
}

resource "google_bigquery_dataset_iam_member" "orchestrator_ops" {
  dataset_id = google_bigquery_dataset.datasets["pipeline_ops"].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = google_service_account.orchestrator.member
}

resource "google_project_iam_member" "orchestrator_bigquery" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = google_service_account.orchestrator.member
}

# ---- Jobs ----

resource "google_storage_bucket_iam_member" "raw_landing" {
  bucket = google_storage_bucket.landing.name
  role   = "roles/storage.objectViewer"
  member = google_service_account.jobs["raw"].member
}

resource "google_bigquery_dataset_iam_member" "jobs_write" {
  for_each   = local.jobs
  dataset_id = google_bigquery_dataset.datasets["pipeline_${each.value}"].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = google_service_account.jobs[each.value].member
}

resource "google_bigquery_dataset_iam_member" "jobs_read" {
  for_each   = { staging = "raw", curation = "staging" }
  dataset_id = google_bigquery_dataset.datasets["pipeline_${each.value}"].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = google_service_account.jobs[each.key].member
}

resource "google_project_iam_member" "jobs_bigquery" {
  for_each = local.jobs
  project  = var.project_id
  role     = "roles/bigquery.jobUser"
  member   = google_service_account.jobs[each.value].member
}

resource "google_pubsub_topic_iam_member" "jobs_publish" {
  for_each = local.jobs
  topic    = google_pubsub_topic.main["job-status"].name
  role     = "roles/pubsub.publisher"
  member   = google_service_account.jobs[each.value].member
}

resource "google_pubsub_topic_iam_member" "jobs_publish_events" {
  for_each = local.jobs
  topic    = google_pubsub_topic.main["pipeline-events"].name
  role     = "roles/pubsub.publisher"
  member   = google_service_account.jobs[each.value].member
}

# ---- Pub/Sub push and Scheduler ----

resource "google_cloud_run_v2_service_iam_member" "invoker" {
  name     = google_cloud_run_v2_service.orchestrator.name
  location = var.region
  role     = "roles/run.invoker"
  member   = google_service_account.invoker.member
}

# ---- Google-managed service agents ----

data "google_storage_project_service_account" "gcs" {}

resource "google_project_service_identity" "pubsub" {
  provider = google-beta
  service  = "pubsub.googleapis.com"
}

locals {
  pubsub_agent = "serviceAccount:${google_project_service_identity.pubsub.email}"
}

resource "google_pubsub_topic_iam_member" "gcs_publisher" {
  topic  = google_pubsub_topic.main["pipeline-events"].name
  role   = "roles/pubsub.publisher"
  member = data.google_storage_project_service_account.gcs.member
}

resource "google_pubsub_topic_iam_member" "dead_letter_publisher" {
  for_each = local.topics
  topic    = google_pubsub_topic.dead_letter[each.key].name
  role     = "roles/pubsub.publisher"
  member   = local.pubsub_agent
}

resource "google_pubsub_subscription_iam_member" "dead_letter_subscriber" {
  for_each     = local.topics
  subscription = google_pubsub_subscription.push[each.key].name
  role         = "roles/pubsub.subscriber"
  member       = local.pubsub_agent
}

resource "google_service_account_iam_member" "pubsub_tokens" {
  service_account_id = google_service_account.invoker.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = local.pubsub_agent
}
