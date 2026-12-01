resource "aws_ebs_volume" "node" {
  count = var.node_count

  availability_zone = aws_instance.node[count.index].availability_zone
  size              = 1
  type              = "gp3"
}

resource "aws_volume_attachment" "node" {
  count = var.node_count

  device_name = "/dev/sdf"
  volume_id   = aws_ebs_volume.node[count.index].id
  instance_id = aws_instance.node[count.index].id
}
