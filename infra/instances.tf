variable "node_count" {
  description = "Number of Keel instances and their EBS volumes."
  type        = number
  default     = 5
}

data "aws_ssm_parameter" "ubuntu_2404_ami" {
  name = "/aws/service/canonical/ubuntu/server/noble/stable/current/amd64/hvm/ebs-gp3/ami-id"
}

resource "aws_instance" "node" {
  count = var.node_count

  ami                         = data.aws_ssm_parameter.ubuntu_2404_ami.value
  instance_type               = "c7i.large"
  key_name                    = aws_key_pair.keel.key_name
  subnet_id                   = element(module.vpc.public_subnets, count.index)
  associate_public_ip_address = true
  vpc_security_group_ids      = [aws_security_group.node.id]

  user_data = file("${path.module}/scripts/start-data.sh")


  tags = {
    Name = "keel-node-${count.index + 1}"
  }

  lifecycle {
    ignore_changes = [ami]
  }
}
