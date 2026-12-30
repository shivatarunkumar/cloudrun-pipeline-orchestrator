# One table per schemas/<dataset>/<table>.json. Add a file to add a table.

locals {
  schema_files = fileset("${path.module}/bigquery/schemas", "*/*.json")
  tables = {
    for f in local.schema_files : trimsuffix(f, ".json") => {
      dataset = dirname(f)
      table   = trimsuffix(basename(f), ".json")
      schema  = file("${path.module}/bigquery/schemas/${f}")
    }
  }
  partition_column = {
    pipeline_raw      = "ingested_at"
    pipeline_staging  = "processed_at"
    pipeline_curation = "processed_at"
    pipeline_ops      = "triggered_at"
  }
}

resource "google_bigquery_dataset" "datasets" {
  for_each                   = toset([for t in local.tables : t.dataset])
  dataset_id                 = each.value
  location                   = var.region
  delete_contents_on_destroy = true
}

resource "google_bigquery_table" "tables" {
  for_each            = local.tables
  dataset_id          = google_bigquery_dataset.datasets[each.value.dataset].dataset_id
  table_id            = each.value.table
  schema              = each.value.schema
  clustering          = each.value.dataset == "pipeline_ops" ? ["pipeline_id", "run_id"] : ["run_id"]
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = local.partition_column[each.value.dataset]
  }
}
