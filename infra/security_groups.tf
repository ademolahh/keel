variable "load_balancer_ingress_cidr_blocks" {
  description = "CIDR blocks allowed to reach the internet-facing load balancer on port 80."
  type        = set(string)
  default     = ["0.0.0.0/0"]

  validation {
    condition     = length(var.load_balancer_ingress_cidr_blocks) > 0
    error_message = "Provide at least one load balancer ingress CIDR block."
  }
}

resource "aws_security_group" "load_balancer" {
  name        = "keel-load-balancer"
  description = "Client access to the Keel load balancer"
  vpc_id      = module.vpc.vpc_id
}

resource "aws_security_group" "node" {
  name        = "keel-node"
  description = "HTTP and Raft traffic for Keel nodes"
  vpc_id      = module.vpc.vpc_id
}

resource "aws_vpc_security_group_ingress_rule" "node_ssh" {
  security_group_id = aws_security_group.node.id
  description       = "SSH from any IPv4 address"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 22
  to_port           = 22
}

resource "aws_vpc_security_group_ingress_rule" "load_balancer_http" {
  for_each          = var.load_balancer_ingress_cidr_blocks
  security_group_id = aws_security_group.load_balancer.id
  description       = "HTTP from approved client networks"
  cidr_ipv4         = each.value
  ip_protocol       = "tcp"
  from_port         = 80
  to_port           = 80
}

resource "aws_vpc_security_group_egress_rule" "load_balancer_to_nodes" {
  security_group_id            = aws_security_group.load_balancer.id
  description                  = "HTTP and health checks to Keel nodes"
  referenced_security_group_id = aws_security_group.node.id
  ip_protocol                  = "tcp"
  from_port                    = 8080
  to_port                      = 8080
}

resource "aws_vpc_security_group_ingress_rule" "node_from_load_balancer" {
  security_group_id            = aws_security_group.node.id
  description                  = "HTTP and health checks from the load balancer"
  referenced_security_group_id = aws_security_group.load_balancer.id
  ip_protocol                  = "tcp"
  from_port                    = 8080
  to_port                      = 8080
}

resource "aws_vpc_security_group_ingress_rule" "node_raft" {
  security_group_id            = aws_security_group.node.id
  description                  = "Raft traffic from other Keel nodes"
  referenced_security_group_id = aws_security_group.node.id
  ip_protocol                  = "tcp"
  from_port                    = 7000
  to_port                      = 7000
}

resource "aws_vpc_security_group_egress_rule" "node_raft" {
  security_group_id            = aws_security_group.node.id
  description                  = "Raft traffic to other Keel nodes"
  referenced_security_group_id = aws_security_group.node.id
  ip_protocol                  = "tcp"
  from_port                    = 7000
  to_port                      = 7000
}

resource "aws_vpc_security_group_ingress_rule" "node_http" {
  security_group_id            = aws_security_group.node.id
  description                  = "Forwarded HTTP requests from other Keel nodes"
  referenced_security_group_id = aws_security_group.node.id
  ip_protocol                  = "tcp"
  from_port                    = 8080
  to_port                      = 8080
}

resource "aws_vpc_security_group_egress_rule" "node_http" {
  security_group_id            = aws_security_group.node.id
  description                  = "Forward HTTP requests to other Keel nodes"
  referenced_security_group_id = aws_security_group.node.id
  ip_protocol                  = "tcp"
  from_port                    = 8080
  to_port                      = 8080
}

resource "aws_vpc_security_group_egress_rule" "node_https" {
  security_group_id = aws_security_group.node.id
  description       = "HTTPS for image pulls and AWS service access"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}
