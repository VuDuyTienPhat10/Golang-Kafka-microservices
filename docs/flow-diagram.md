# Project flow

## Architecture diagram (Mermaid)

```mermaid
flowchart LR
    subgraph Client
        A[HTTP POST /publish\nJSON: user_id, event, ts]
    end

    subgraph Docker Network
        subgraph producer-service["Producer Service (Go :8080)"]
            B[Validate input\nKey = user_id\nPublish to Kafka]
        end

        subgraph kafka["Kafka (KRaft)"]
            C[Topic: demo.events]
        end

        subgraph consumer-service["Consumer Service (Go)"]
            D[Subscribe\nParse JSON\nLog + process 100-300ms]
        end
    end

    A -->|"1. POST"| B
    B -->|"2. Publish"| C
    C -->|"3. Consume (group: demo-consumer-group)"| D
```

## Sequence

1. **Client** sends `POST /publish` with `{"user_id":"u123","event":"signup","ts":1700000000}`.
2. **Producer** validates, sets message key = `user_id`, publishes to topic `demo.events`.
3. **Kafka** stores the message; same key keeps ordering per user.
4. **Consumer** reads from `demo.events`, logs metadata, simulates processing, commits offset.

## Visual

See also: [../assets/kafka-demo-flow.png](../assets/kafka-demo-flow.png)
