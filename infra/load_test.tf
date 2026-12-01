resource "aws_security_group" "load_test" {
  name        = "keel-load-test"
  description = "Access for the Keel load test instance"
  vpc_id      = module.vpc.vpc_id
}

resource "aws_vpc_security_group_ingress_rule" "load_test_ssh" {
  security_group_id = aws_security_group.load_test.id
  description       = "SSH access"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 22
  to_port           = 22
}

resource "aws_vpc_security_group_egress_rule" "load_test_http" {
  security_group_id = aws_security_group.load_test.id
  description       = "HTTP load test traffic to the load balancer"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 80
  to_port           = 80
}

resource "aws_vpc_security_group_egress_rule" "load_test_https" {
  security_group_id = aws_security_group.load_test.id
  description       = "HTTPS for the k6 package repository"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

resource "aws_instance" "load_test" {
  ami                         = data.aws_ssm_parameter.ubuntu_2404_ami.value
  instance_type               = "c7i.large"
  key_name                    = aws_key_pair.keel.key_name
  subnet_id                   = module.vpc.public_subnets[0]
  associate_public_ip_address = true
  vpc_security_group_ids      = [aws_security_group.load_test.id]
  user_data                   = file("${path.module}/scripts/start-load-test.sh")
  user_data_replace_on_change = true

  tags = {
    Name = "keel-load-test"
  }

  lifecycle {
    ignore_changes = [ami]
  }
}
