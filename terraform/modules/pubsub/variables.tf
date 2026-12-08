variable "project_id" {
  type = string
}

variable "name_prefix" {
  type = string
}

variable "labels" {
  type    = map(string)
  default = {}
}

variable "ack_deadline_seconds" {
  description = "Message acknowledgement deadline in seconds"
  type        = number
  default     = 30
}

variable "max_delivery_attempts" {
  description = "Max delivery attempts before routing messages to the dead-letter topic"
  type        = number
  default     = 5
}
