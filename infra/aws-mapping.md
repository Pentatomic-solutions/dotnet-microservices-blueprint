# Local-to-AWS Production Mapping

This reference maps every component in `docker-compose.yml` to its managed AWS production equivalent.

| Local Component | Production AWS Equivalent | Key Operational Differences |
| :--- | :--- | :--- |
| `Pentatomic.Gateway` (YARP) | AWS API Gateway / ALB + YARP on ECS Fargate or EKS | Edge TLS via ACM, AWS WAF rules, Cognito/OIDC authorizer, distributed Valkey rate limits |
| `orders-db`, `inventory-db`, `payments-db` | Separate Amazon RDS for PostgreSQL / Aurora PostgreSQL logical databases (or dedicated clusters) + RDS Proxy | Automated Multi-AZ failover, KMS encryption, Secrets Manager rotation, IAM DB auth |
| `rabbitmq` (topic exchange + DLX/DLQ) | Amazon SNS/EventBridge fan-out → per-consumer Amazon SQS FIFO queues + DLQ | Zero broker patching, native IAM scoping, CloudWatch `ApproximateAgeOfOldestMessage` alarms |
| `OutboxPublisherWorker` | Same `BackgroundService` (1 replica or lease lock) / Debezium / EventBridge Pipes | Use `SELECT ... FOR UPDATE SKIP LOCKED` on PostgreSQL for multi-replica publishers |
| `jaeger` (OTLP `:4317`) | AWS Distro for OpenTelemetry (ADOT) Collector → Grafana Tempo / X-Ray + Mimir + Loki | Tail sampling, PII scrubbing processor, S3-backed long-term trace storage |
| `Pentatomic.Notifications.Worker` | ECS Fargate / EKS worker + Amazon SES / SNS / Webhook Dispatcher | Idempotent durable inbox table or DynamoDB conditional write (`attribute_not_exists`) |
