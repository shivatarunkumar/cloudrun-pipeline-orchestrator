output "orchestrator_url" {
  value = google_cloud_run_v2_service.orchestrator.uri
}

output "landing_bucket" {
  value = google_storage_bucket.landing.name
}
