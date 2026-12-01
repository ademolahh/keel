output "node_public_dns" {
  description = "Public DNS names of the Keel nodes."
  value       = aws_instance.node[*].public_dns
}

output "load_balancer_dns_name" {
  description = "Public DNS name of the Keel load balancer."
  value       = aws_lb.keel.dns_name
}

output "load_balancer_url" {
  description = "HTTP URL of the Keel load balancer."
  value       = "http://${aws_lb.keel.dns_name}"
}

output "load_test_public_dns" {
  description = "Public DNS name of the Keel load test instance."
  value       = aws_instance.load_test.public_dns
}
