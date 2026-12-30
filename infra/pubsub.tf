locals {
  topics = {
    "pipeline-events" = "/event-processor" # file notifications and STAGE_COMPLETED: triggers jobs
    "job-status"      = "/job-status"      # updates the tracking table
  }
}

resource "google_pubsub_topic" "main" {
  for_each = local.topics
  name     = each.key
}

resource "google_pubsub_topic" "dead_letter" {
  for_each = local.topics
  name     = "${each.key}-dead-letter"
}

# Without a subscription, a dead-letter topic drops what it receives.
resource "google_pubsub_subscription" "dead_letter" {
  for_each                   = local.topics
  name                       = "${each.key}-dead-letter"
  topic                      = google_pubsub_topic.dead_letter[each.key].id
  message_retention_duration = "604800s"
  expiration_policy {
    ttl = ""
  }
}

resource "google_pubsub_subscription" "push" {
  for_each             = local.topics
  name                 = "${each.key}-push"
  topic                = google_pubsub_topic.main[each.key].id
  ack_deadline_seconds = 60

  push_config {
    push_endpoint = "${google_cloud_run_v2_service.orchestrator.uri}${each.value}"
    oidc_token {
      service_account_email = google_service_account.invoker.email
      audience              = google_cloud_run_v2_service.orchestrator.uri
    }
  }
  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "600s"
  }
  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.dead_letter[each.key].id
    max_delivery_attempts = 10
  }
  expiration_policy {
    ttl = ""
  }

  depends_on = [
    google_cloud_run_v2_service_iam_member.invoker,
    google_pubsub_topic_iam_member.dead_letter_publisher,
  ]
}

resource "google_storage_notification" "file_arrival" {
  bucket         = google_storage_bucket.landing.name
  topic          = google_pubsub_topic.main["pipeline-events"].id
  payload_format = "JSON_API_V1"
  event_types    = ["OBJECT_FINALIZE"]
  depends_on     = [google_pubsub_topic_iam_member.gcs_publisher, google_pubsub_subscription.push]
}
