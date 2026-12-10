output "instance_name" {
  description = "Cloud SQL instance name"
  value       = google_sql_database_instance.core.name
}

output "instance_connection_name" {
  description = "Cloud SQL instance connection name"
  value       = google_sql_database_instance.core.connection_name
}

output "private_ip_address" {
  description = "Private IP address of the Cloud SQL instance"
  value       = google_sql_database_instance.core.private_ip_address
}

output "database_name" {
  description = "Core banking database name"
  value       = google_sql_database.core_banking.name
}

output "db_user" {
  description = "Application database user name"
  value       = google_sql_user.app.name
}

output "db_password" {
  description = "Generated password for the application database user"
  value       = random_password.db_password.result
  sensitive   = true
}

output "db_password_secret_id" {
  description = "Secret Manager secret ID storing the Cloud SQL application password"
  value       = google_secret_manager_secret.db_password.secret_id
}

output "db_password_secret_name" {
  description = "Full Secret Manager resource name storing the Cloud SQL application password"
  value       = google_secret_manager_secret.db_password.name
}
