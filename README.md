# CloudPulse: Event-Driven Order Platform

An order service publishes events to Kafka. A consumer processes them and updates inventory in PostgreSQL.

~~~mermaid
flowchart LR
  Client --> API[Order service] --> DB[(PostgreSQL)]
  API --> Kafka --> Consumer[Order consumer] --> DB
  Git[GitHub] --> Argo[Argo CD] --> K8s[Local Kubernetes]
  Prom[Prometheus] --> Grafana
~~~

## Stack
Python, Kafka, PostgreSQL, Docker Compose, Kubernetes, Argo CD, GitHub Actions, Prometheus, Grafana

## Tested
- Orders flow from the API through Kafka to inventory
- Orders wait in Kafka while the consumer is stopped, then get processed (Docker Compose)
- PostgreSQL data survives pod replacement
- Order service scaled to 2 replicas through Git with Argo CD

## Known limitations
- Order status stays `pending`
- No dead letter queue
- Kafka in Kubernetes has no persistent storage
- Monitoring runs on Docker Compose only
- Runs locally, no cloud deployment

## Screenshots
### Consumer lag: backlog and recovery
![Consumer lag](docs/images/consumer-lag.png)

### Argo CD
![Argo CD](docs/images/argocd.png)
