resource "aws_ecr_repository" "keel" {
  name                 = "keel"
  image_tag_mutability = "MUTABLE"
}