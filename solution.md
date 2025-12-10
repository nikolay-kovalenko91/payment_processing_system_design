# Payment Processing Platform — AWS Migration & Scale Solution

## Executive Summary

This document presents an architectural solution for migrating a payment processing platform from on-premises infrastructure to AWS, addressing 10x traffic growth, real-time fraud detection, and high-volume webhook processing requirements.

**Key Constraints:**
- Timeline: 6 months
- Team: 4 backend engineers
- Budget: Cost-optimized
- Compliance: PCI DSS, EU data residency
- Target SLA: 99.9% uptime

---

## 1. Architecture Overview

### 1.1 Assumptions

| Area | Assumption | Rationale |
|------|-----------|-----------|
| **PCI DSS** | Tokenization via PSP (Stripe/Adyen) — no raw PAN storage | Full PCI Level 1 compliance requires $200K+/year and dedicated security team |
| **Fraud Data** | Limited labeled historical data | Current system uses "manual batch processing" |
| **Webhooks** | Async acknowledgment acceptable (202 Accepted) | Industry standard for high-volume webhook processing |
| **Traffic** | Gradual ramp-up with 3-5x peaks | Enterprise integrations don't switch 100% overnight |
| **Database** | ~50-100GB current size | 2 years × 50K txn/day × ~1KB/txn |
| **Migration** | Maintenance windows acceptable for non-critical paths | Zero-downtime for payment API only |
| **DR Strategy** | Active-passive (not active-active) | Active-active requires complex conflict resolution |

### 1.2 Problem Analysis — Current Bottlenecks

| Bottleneck | Current Impact | Risk at 10x Scale |
|------------|---------------|-------------------|
| **Single PostgreSQL** | 800ms avg response | Database becomes primary bottleneck |
| **Monolithic Django** | All-or-nothing scaling | Cannot scale payment processing independently |
| **Batch Fraud Detection** | Fraud detected hours later | 300% fraud increase accelerates losses |
| **No Auto-scaling** | Manual capacity management | Cannot handle traffic spikes |
| **Single Region** | No redundancy | Cannot meet 99.9% SLA |

### 1.3 Target Architecture

**Primary Region:** eu-central-1 (Frankfurt)  
**DR Region:** eu-west-1 (Ireland)

> Both regions are within the European Union, ensuring compliance with EU data residency requirements.

```mermaid
graph TB
    subgraph Internet
        Users([👤 Merchants & Users])
        GovAPI([🏛️ Government Webhook API])
        PSP([💳 PSP - Stripe/Adyen])
    end

    subgraph AWS[AWS Cloud - eu-central-1 Frankfurt]
        subgraph Edge[Edge Layer]
            R53[Route 53]
            CF[CloudFront CDN]
            WAF[AWS WAF]
        end

        subgraph API[API Layer]
            APIGW[API Gateway<br/>Rate Limiting]
            ALB[Application<br/>Load Balancer]
        end

        subgraph Compute[Compute - ECS Fargate]
            PS[Payment Service<br/>Auto-scale 3-30]
            MS[Merchant Service]
            WW[Webhook Workers<br/>Auto-scale]
        end

        subgraph Fraud[Fraud Detection]
            FD[AWS Fraud Detector<br/>< 100ms]
        end

        subgraph Queue[Message Queues - SQS]
            SQS1[Webhook Queue]
            SQS2[Notification Queue]
            DLQ[Dead Letter Queue]
        end

        subgraph Data[Data Layer]
            Aurora[(Aurora PostgreSQL<br/>Writer + 3 Readers)]
            Redis[(ElastiCache Redis<br/>Cache + Idempotency)]
            S3[(S3<br/>Archive)]
        end

        subgraph Monitor[Observability]
            CW[CloudWatch]
            XRay[X-Ray Tracing]
        end
    end

    subgraph DR[DR Region - eu-west-1 Ireland]
        AuroraDR[(Aurora Global<br/>Secondary)]
    end

    Users --> R53 --> CF --> WAF --> APIGW
    GovAPI --> APIGW
    APIGW --> ALB --> PS & MS
    APIGW --> SQS1 --> WW
    
    PS --> FD
    PS --> Aurora & Redis
    PS <--> PSP
    
    WW --> Aurora & S3
    SQS1 -.-> DLQ
    
    Aurora -.->|Replication| AuroraDR
    
    PS & WW --> CW & XRay
```

### 1.4 Technology Choices

| Component | AWS Service | Justification |
|-----------|-------------|---------------|
| **Compute** | ECS Fargate | Serverless containers, auto-scaling, no EC2 management |
| **Database** | Aurora PostgreSQL | PostgreSQL compatible, 5x throughput, Global Database for DR |
| **Cache** | ElastiCache Redis | Sessions, rate limiting, idempotency keys |
| **Queue** | SQS | Managed, scales to any volume, built-in DLQ |
| **Fraud Detection** | AWS Fraud Detector | Managed ML, <100ms latency, no ML expertise required |
| **CDN/Edge** | CloudFront + WAF | DDoS protection, geo-blocking |

---

## 2. System Design

### 2.1 Payment Transaction Flow

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant GW as API Gateway
    participant PS as Payment Service
    participant R as Redis
    participant FD as Fraud Detector
    participant DB as Aurora DB
    participant PSP as PSP (Stripe)

    C->>GW: POST /payments<br/>Idempotency-Key: uuid-123
    GW->>GW: Rate limit check
    GW->>PS: Forward request
    
    PS->>R: GET idempotency:uuid-123
    R-->>PS: Not found
    
    PS->>FD: Score transaction
    FD-->>PS: Score: 15 (approve)
    
    PS->>DB: INSERT payment (PENDING)
    
    rect rgb(255, 240, 240)
        Note over PS,PSP: Circuit Breaker Protected
        PS->>PSP: Charge card
        PSP-->>PS: Success + auth_code
    end
    
    PS->>DB: UPDATE status = SUCCESS
    PS->>R: SET idempotency:uuid-123 (24h TTL)
    
    PS-->>C: 200 OK + payment_id
```

**Key Patterns:**

| Pattern | Purpose | Implementation |
|---------|---------|----------------|
| **Idempotency Key** | Prevent double charges on retry | Redis with 24h TTL |
| **Circuit Breaker** | Protect from PSP failures | 5 failures → open 30s |
| **Fraud Scoring** | Block suspicious transactions | Score < 30: approve, ≥ 70: block |

### 2.2 Webhook Processing Flow

```mermaid
sequenceDiagram
    autonumber
    participant Gov as Government API
    participant GW as API Gateway
    participant SQS as SQS Queue
    participant W as Webhook Worker
    participant R as Redis
    participant DB as Aurora DB
    participant DLQ as Dead Letter Queue

    Gov->>GW: POST /webhooks/compliance
    GW->>GW: Validate signature
    GW->>SQS: Enqueue message
    GW-->>Gov: 202 Accepted (< 100ms)
    
    loop Process Queue
        W->>SQS: Poll messages (batch=10)
        SQS-->>W: Messages
        
        W->>R: Check webhook:{id}
        
        alt Already processed
            W->>W: Skip
        else New webhook
            W->>R: SET webhook:{id} = processing
            W->>DB: Update transaction
            W->>R: SET webhook:{id} = processed
            W->>SQS: Delete message
        end
    end
    
    Note over SQS,DLQ: After 3 failures → DLQ
```

**Capacity Planning:**
- 500K webhooks/day ≈ 6/sec average, ~30/sec peak
- Processing time: ~200ms per webhook
- Workers needed: 6-12 concurrent (auto-scaled)

---

## 3. Key Design Decisions

### 3.1 Handling 10x Traffic Increase

| Layer | Current | Target | Solution |
|-------|---------|--------|----------|
| **API** | 3 instances | 3-30 containers | ECS auto-scaling (CPU 70%) |
| **DB Reads** | Single PostgreSQL | 1 Writer + 3 Readers | Aurora read replicas |
| **Caching** | Basic Redis | 3-node cluster | ElastiCache for configs, sessions |

**Capacity:** 500K txn/day = ~6 TPS avg, ~30 TPS peak — well within Aurora capabilities (100K+ TPS).

### 3.2 Real-Time Fraud Detection

**Strategy: Phased Approach**

```mermaid
graph LR
    subgraph Phase1[Phase 1: Months 1-4]
        T1[Transaction] --> FD1[AWS Fraud Detector]
        FD1 --> D1{Decision}
    end
    
    subgraph Phase2[Phase 2: Months 5+]
        T2[Transaction] --> FD2[AWS Fraud Detector]
        T2 --> RE[Rules Engine]
        FD2 --> AGG[Aggregator]
        RE --> AGG
        AGG --> D2{Decision}
    end
    
    Phase1 -.->|After gaining<br/>operational experience| Phase2
```

#### Phase 1: AWS Fraud Detector Only

| Advantage | Explanation |
|-----------|-------------|
| Fast time-to-market | Ready out of the box |
| No ML expertise needed | Team focuses on migration |
| Managed service | No infrastructure overhead |

| Trade-off | Mitigation |
|-----------|-----------|
| Less control | Acceptable for launch |
| Cost ($0.01-0.05/check) | Budget ~$10K/month |
| Black box decisions | Add rules in Phase 2 |

#### Phase 2: Hybrid (AWS + Rules Engine)

**Why add Rules later:**
- **Operational experience** — understand real fraud patterns first
- **Quick response** — new fraud pattern → add rule in 30 min (vs. days for ML)
- **Transparency** — rules are explainable to customers
- **Cost optimization** — rules pre-filter, reducing Fraud Detector calls

### 3.3 Processing 500K+ Webhooks/Day

**Key Patterns Implemented:**

1. **Queue First, Process Later** — API Gateway → SQS → 202 Accepted immediately
2. **Idempotency** — Redis tracks processed webhook IDs
3. **Dead Letter Queue** — Failed after 3 retries → DLQ for investigation
4. **Archival** — S3 for audit compliance

### 3.4 Resilience Patterns

```mermaid
graph TB
    subgraph Idempotency[Idempotency Key Pattern]
        I1[Client sends<br/>Idempotency-Key header]
        I2[Server checks Redis]
        I3{Key exists?}
        I4[Return cached result]
        I5[Process & cache result]
        
        I1 --> I2 --> I3
        I3 -->|Yes| I4
        I3 -->|No| I5
    end
    
    subgraph Circuit[Circuit Breaker Pattern]
        C1[Call PSP]
        C2{Circuit state?}
        C3[Execute call]
        C4[Fast fail]
        C5{Success?}
        C6[Reset counter]
        C7[Increment failures]
        C8{Threshold?}
        C9[Open circuit 30s]
        
        C1 --> C2
        C2 -->|Closed| C3
        C2 -->|Open| C4
        C3 --> C5
        C5 -->|Yes| C6
        C5 -->|No| C7 --> C8
        C8 -->|≥5 failures| C9
    end
```

---

## 4. Migration Approach

### Strangler Fig Pattern

Gradual migration without big-bang cutover.

**Benefits:**
- Zero risk of total failure — old system operational until proven
- Incremental validation — test each component before traffic
- Easy rollback — DNS switch back in minutes

### Migration Phases

| Phase | Weeks | Objective | Key Activities |
|-------|-------|-----------|----------------|
| **1. Foundation** | 1-4 | AWS infra ready | VPC, ECS, API Gateway, CI/CD, CloudWatch |
| **2. Data Layer** | 3-10 | DB synchronized | Aurora setup, DMS replication, ElastiCache |
| **3. Services** | 5-16 | Shadow deployment | Containerize Django, Webhook Service, Fraud integration, load testing |
| **4. Cutover** | 17-22 | 100% on AWS | 10% → 50% → 100% traffic via Route 53 |

### Cutover Strategy

| Week | Traffic | Monitoring | Rollback |
|------|---------|------------|----------|
| 17-18 | 10% (canary) | Error rate < 1%, P99 < 500ms | DNS failback < 5 min |
| 19-20 | 50% | Extended monitoring | DNS failback < 5 min |
| 21-22 | 100% | Full production | DMS reverse sync ready |

---

## 5. Operational Considerations

### 5.1 Monitoring & Alerting

| Metric | Warning | Critical |
|--------|---------|----------|
| API P99 Latency | > 500ms | > 1000ms |
| Error Rate (5xx) | > 0.5% | > 1% |
| Fraud Detection P99 | > 80ms | > 100ms |
| SQS Queue Depth | > 1000 | > 5000 |
| DLQ Depth | > 10 | > 100 |
| Circuit Breaker | - | Open |

### 5.2 Security Controls (PCI DSS)

| Requirement | Implementation |
|-------------|----------------|
| Network segmentation | Private subnets for DB/services |
| Encryption at rest | Aurora, S3 with KMS |
| Encryption in transit | TLS 1.2+ everywhere |
| Access control | IAM roles, no static credentials |
| Audit logging | CloudTrail, VPC Flow Logs |

### 5.3 Cost Estimation (Monthly)

| Service | Est. Cost |
|---------|-----------|
| ECS Fargate | $800 |
| Aurora PostgreSQL | $1,500 |
| ElastiCache | $600 |
| API Gateway + SQS | $250 |
| AWS Fraud Detector | $5,000-15,000 |
| CloudFront + WAF | $300 |
| Monitoring | $150 |
| **Total** | **~$8,600-18,600** |

*Note: Savings Plans can reduce compute by 30-40%*

---

## 6. Risks & Mitigations

| Risk | Impact | Mitigation |
|------|--------|------------|
| Data loss during migration | Critical | DMS continuous replication |
| Performance regression | High | Load testing before cutover |
| PSP integration failure | High | Circuit breaker pattern |
| Webhook backlog | Medium | Auto-scaling workers, DLQ alerts |
| Double charging | Critical | Idempotency keys mandatory |
| Team bandwidth | High | Prioritize critical path |

---

## 7. Future Improvements

| Improvement | When | Benefit |
|-------------|------|---------|
| Custom ML fraud model | 6+ months | Better accuracy with own data |
| Rules Engine for fraud | 5+ months | Quick response to new patterns |
| Multi-region active-active | 12+ months | Lower global latency |
| Microservices decomposition | As team grows | Independent scaling |

---

*Document Version: 2.0 | December 2024*
