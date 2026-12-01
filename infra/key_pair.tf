resource "aws_key_pair" "keel" {
  key_name   = "keel"
  public_key = file("~/.ssh/keel.pub")
}
