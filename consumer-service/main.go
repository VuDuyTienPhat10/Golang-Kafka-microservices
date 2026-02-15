package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	_ "github.com/jackc/pgx/v5/stdlib"
)

const defaultTopic = "demo.events"
const defaultBrokers = "localhost:9092"
const defaultGroupID = "demo-consumer-group"
const defaultDatabaseURL = "postgres://app:secret@localhost:5432/consumer_db?sslmode=disable"

type EventMessage struct {
	UserID string `json:"user_id"`
	Event  string `json:"event"`
	Ts     int64  `json:"ts"`
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func initConsumerDB(db *sql.DB) error {
	_, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS processed_events (
			id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
			user_id         TEXT NOT NULL,
			event           TEXT NOT NULL,
			ts              BIGINT NOT NULL,
			kafka_topic     TEXT NOT NULL,
			kafka_partition INT NOT NULL,
			kafka_offset    BIGINT NOT NULL,
			processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)
	`)
	return err
}

func main() {
	brokers := env("KAFKA_BROKERS", defaultBrokers)
	topic := env("KAFKA_TOPIC", defaultTopic)
	groupID := env("KAFKA_GROUP_ID", defaultGroupID)
	dsn := env("DATABASE_URL", defaultDatabaseURL)

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		log.Fatalf("failed to open database: %v", err)
	}
	defer db.Close()

	if err := db.Ping(); err != nil {
		log.Fatalf("database ping failed: %v", err)
	}
	if err := initConsumerDB(db); err != nil {
		log.Fatalf("failed to init consumer DB: %v", err)
	}
	log.Println("[INFO] consumer database connected")

	config := sarama.NewConfig()
	config.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategyRoundRobin()}
	config.Consumer.Offsets.Initial = sarama.OffsetNewest
	config.Version = sarama.V3_0_0_0
	config.Consumer.Group.Session.Timeout = 20 * time.Second
	config.Consumer.Group.Heartbeat.Interval = 3 * time.Second
	config.Consumer.MaxProcessingTime = 30 * time.Second

	client, err := sarama.NewConsumerGroup([]string{brokers}, groupID, config)
	if err != nil {
		log.Fatalf("failed to create consumer group: %v", err)
	}
	defer client.Close()

	handler := &ConsumerHandler{db: db}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig
		log.Println("[INFO] received shutdown signal, closing consumer...")
		cancel()
	}()

	log.Printf("[INFO] consumer started topic=%s group=%s brokers=%s", topic, groupID, brokers)

	for {
		if err := client.Consume(ctx, []string{topic}, handler); err != nil {
			if err == context.Canceled {
				break
			}
			log.Printf("[ERROR] consume: %v", err)
		}
		if ctx.Err() != nil {
			break
		}
	}

	log.Println("[INFO] consumer stopped gracefully")
}

type ConsumerHandler struct {
	db *sql.DB
}

func (h *ConsumerHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (h *ConsumerHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (h *ConsumerHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		var event EventMessage
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			log.Printf("[WARN] invalid JSON at partition=%d offset=%d: %v", msg.Partition, msg.Offset, err)
			session.MarkMessage(msg, "")
			continue
		}

		key := string(msg.Key)
		log.Printf("[INFO] received topic=%s partition=%d offset=%d key=%s payload=%+v",
			msg.Topic, msg.Partition, msg.Offset, key, event)

		// Simulate processing (100–300ms)
		delay := 100 + (msg.Offset % 200)
		time.Sleep(time.Duration(delay) * time.Millisecond)

		_, err := h.db.Exec(
			`INSERT INTO processed_events (user_id, event, ts, kafka_topic, kafka_partition, kafka_offset) VALUES ($1, $2, $3, $4, $5, $6)`,
			event.UserID, event.Event, event.Ts, msg.Topic, msg.Partition, msg.Offset,
		)
		if err != nil {
			log.Printf("[ERROR] failed to persist event to DB: %v", err)
			// Do not MarkMessage so it can be retried
			continue
		}

		log.Printf("[INFO] processed topic=%s partition=%d offset=%d key=%s", msg.Topic, msg.Partition, msg.Offset, key)
		session.MarkMessage(msg, "")
	}
	return nil
}
