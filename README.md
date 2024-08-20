A task scheduler that spreads cron jobs over several workers. The scheduler uses etcd for coordination and sends tasks to workers through Kafka or NATS. Tasks that keep failing end up in a dead letter queue that you can read and clean through the API.

REST on 8080 handles tasks, the queue and /health. gRPC is on 9090 and Prometheus metrics on 8081. The addresses are in config.yaml. cmd has two programs, scheduler and worker.

    docker compose up -d

starts etcd, Kafka, NATS and the rest of the stack.
