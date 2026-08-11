output "environment" {
  value = var.environment
}

output "network_name" {
  value = docker_network.sigma_network.name
}