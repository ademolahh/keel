resource "aws_lb_target_group" "keel" {
  name        = "keel-nodes"
  port        = 8080
  protocol    = "HTTP"
  target_type = "instance"
  vpc_id      = module.vpc.vpc_id

  health_check {
    path                = "/leader/healthz"
    protocol            = "HTTP"
    matcher             = "200"
    interval            = 5
    timeout             = 2
    healthy_threshold   = 2
    unhealthy_threshold = 2
  }
}

resource "aws_lb_target_group_attachment" "node" {
  count = var.node_count

  target_group_arn = aws_lb_target_group.keel.arn
  target_id        = aws_instance.node[count.index].id
  port             = 8080
}
