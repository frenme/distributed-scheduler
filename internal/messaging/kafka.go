package messaging

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"distributed-scheduler/internal/models"
)

type KafkaClient struct {
	writer *kafka.Writer
	reader *kafka.Reader
	topic  string
}

func NewKafkaClient(brokers []string, topic, groupID string) *KafkaClient {
	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.LeastBytes{},
		BatchTimeout: 10 * time.Millisecond,
		BatchSize:    1,
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		Topic:    topic,
		GroupID:  groupID,
		MinBytes: 10e3,
		MaxBytes: 10e6,
	})

	return &KafkaClient{
		writer: writer,
		reader: reader,
		topic:  topic,
	}
}

func (k *KafkaClient) SendTask(ctx context.Context, task *models.Task) error {
	taskBytes, err := json.Marshal(task)
	if err != nil {
		return fmt.Errorf("failed to marshal task: %w", err)
	}

	message := kafka.Message{
		Key:   []byte(task.ID),
		Value: taskBytes,
		Headers: []kafka.Header{
			{Key: "type", Value: []byte("task")},
			{Key: "timestamp", Value: []byte(time.Now().Format(time.RFC3339))},
		},
	}

	return k.writer.WriteMessages(ctx, message)
}

func (k *KafkaClient) ReceiveTask(ctx context.Context) (*models.Task, error) {
	msg, err := k.reader.ReadMessage(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to read message: %w", err)
	}

	var task models.Task
	if err := json.Unmarshal(msg.Value, &task); err != nil {
		return nil, fmt.Errorf("failed to unmarshal task: %w", err)
	}

	return &task, nil
}

func (k *KafkaClient) SendJobResult(ctx context.Context, job *models.Job) error {
	jobBytes, err := json.Marshal(job)
	if err != nil {
		return fmt.Errorf("failed to marshal job: %w", err)
	}

	message := kafka.Message{
		Key:   []byte(job.ID),
		Value: jobBytes,
		Headers: []kafka.Header{
			{Key: "type", Value: []byte("job_result")},
			{Key: "task_id", Value: []byte(job.TaskID)},
		},
	}

	return k.writer.WriteMessages(ctx, message)
}

func (k *KafkaClient) Close() error {
	if err := k.writer.Close(); err != nil {
		return err
	}
	return k.reader.Close()
}