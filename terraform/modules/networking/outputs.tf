output "network_id" {
  description = "VPC network ID"
  value       = google_compute_network.vpc.id
}

output "network_name" {
  description = "VPC network name"
  value       = google_compute_network.vpc.name
}

output "network_self_link" {
  description = "VPC network self_link"
  value       = google_compute_network.vpc.self_link
}

output "subnet_id" {
  description = "Primary subnet ID"
  value       = google_compute_subnetwork.primary.id
}

output "subnet_name" {
  description = "Primary subnet name"
  value       = google_compute_subnetwork.primary.name
}

output "subnet_self_link" {
  description = "Primary subnet self_link"
  value       = google_compute_subnetwork.primary.self_link
}

output "pods_range_name" {
  description = "Secondary IP range name for pods"
  value       = "${var.name_prefix}-pods"
}

output "services_range_name" {
  description = "Secondary IP range name for services"
  value       = "${var.name_prefix}-services"
}

output "private_vpc_connection" {
  description = "Private service networking connection ID"
  value       = google_service_networking_connection.private_vpc_connection.id
}
