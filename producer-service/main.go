package main

import (
	"database/sql"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/IBM/sarama"
	_ "github.com/jackc/pgx/v5/stdlib"
)

const defaultPort = "8080"
const defaultTopic = "demo.events"
const defaultBrokers = "localhost:9092"
const defaultDatabaseURL = "postgres://app:secret@localhost:5432/producer_db?sslmode=disable"

type PublishRequest struct {
	UserID string `json:"user_id"`
	Event  string `json:"event"`
	Ts     int64  `json:"ts"`
}

type PublishResponse struct {
	OK        bool   `json:"ok"`
	Message   string `json:"message,omitempty"`
	Topic     string `json:"topic,omitempty"`
	Key       string `json:"key,omitempty"`
	Partition int32  `json:"partition,omitempty"`
	Offset    int64  `json:"offset,omitempty"`
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func initProducerDB(db *sql.DB) error {
	_, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS event_log (
			id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
			user_id         TEXT NOT NULL,
			event           TEXT NOT NULL,
			ts              BIGINT NOT NULL,
			kafka_topic     TEXT NOT NULL,
			kafka_partition INT NOT NULL,
			kafka_offset    BIGINT NOT NULL,
			created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)
	`)
	return err
}

func main() {
	brokers := env("KAFKA_BROKERS", defaultBrokers)
	topic := env("KAFKA_TOPIC", defaultTopic)
	port := env("PORT", defaultPort)
	dsn := env("DATABASE_URL", defaultDatabaseURL)

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		log.Fatalf("failed to open database: %v", err)
	}
	defer db.Close()

	if err := db.Ping(); err != nil {
		log.Fatalf("database ping failed: %v", err)
	}
	if err := initProducerDB(db); err != nil {
		log.Fatalf("failed to init producer DB: %v", err)
	}
	log.Println("[INFO] producer database connected")

	config := sarama.NewConfig()
	config.Producer.RequiredAcks = sarama.WaitForLocal
	config.Producer.Retry.Max = 5
	config.Producer.Return.Successes = true
	config.Producer.Timeout = 10 * time.Second
	config.Version = sarama.V3_0_0_0

	producer, err := sarama.NewSyncProducer([]string{brokers}, config)
	if err != nil {
		log.Fatalf("failed to create Kafka producer: %v", err)
	}
	defer producer.Close()

	http.HandleFunc("/publish", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req PublishRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			log.Printf("[ERROR] invalid JSON: %v", err)
			http.Error(w, `{"ok":false,"message":"invalid JSON"}`, http.StatusBadRequest)
			return
		}

		if req.UserID == "" {
			log.Printf("[ERROR] missing user_id")
			respondJSON(w, http.StatusBadRequest, PublishResponse{OK: false, Message: "user_id is required"})
			return
		}
		if req.Event == "" {
			log.Printf("[ERROR] missing event")
			respondJSON(w, http.StatusBadRequest, PublishResponse{OK: false, Message: "event is required"})
			return
		}
		if req.Ts == 0 {
			req.Ts = time.Now().Unix()
		}

		payload, _ := json.Marshal(req)
		msg := &sarama.ProducerMessage{
			Topic: topic,
			Key:   sarama.StringEncoder(req.UserID),
			Value: sarama.ByteEncoder(payload),
		}

		log.Printf("[INFO] received request user_id=%s event=%s ts=%d", req.UserID, req.Event, req.Ts)

		partition, offset, err := producer.SendMessage(msg)
		if err != nil {
			log.Printf("[ERROR] publish failed: %v", err)
			respondJSON(w, http.StatusInternalServerError, PublishResponse{OK: false, Message: err.Error()})
			return
		}

		log.Printf("[INFO] published topic=%s key=%s partition=%d offset=%d", topic, req.UserID, partition, offset)

		_, err = db.Exec(
			`INSERT INTO event_log (user_id, event, ts, kafka_topic, kafka_partition, kafka_offset) VALUES ($1, $2, $3, $4, $5, $6)`,
			req.UserID, req.Event, req.Ts, topic, partition, offset,
		)
		if err != nil {
			log.Printf("[WARN] failed to log event to DB (event still published): %v", err)
		}

		respondJSON(w, http.StatusOK, PublishResponse{
			OK: true, Topic: topic, Key: req.UserID, Partition: partition, Offset: offset,
		})
	})

	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if err := db.Ping(); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte("DB unhealthy"))
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	addr := ":" + port
	log.Printf("[INFO] producer listening on %s (topic=%s brokers=%s)", addr, topic, brokers)
	if err := http.ListenAndServe(addr, nil); err != nil {
		log.Fatalf("http server: %v", err)
	}
}

func respondJSON(w http.ResponseWriter, status int, body PublishResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body)
}
