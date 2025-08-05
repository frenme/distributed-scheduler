package messaging

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"distributed-scheduler/internal/models"
)

type NATSClient struct {
	conn    *nats.Conn
	subject string
}

func NewNATSClient(url, subject string) (*NATSClient, error) {
	conn, err := nats.Connect(url,
		nats.ReconnectWait(time.Second),
		nats.MaxReconnects(-1),
		nats.PingInterval(20*time.Second),
		nats.MaxPingsOutstanding(5),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to NATS: %w", err)
	}

	return &NATSClient{
		conn:    conn,
		subject: subject,
	}, nil
}

func (n *NATSClient) SendTask(ctx context.Context, task *models.Task) error {
	taskBytes, err := json.Marshal(task)
	if err != nil {
		return fmt.Errorf("failed to marshal task: %w", err)
	}

	subject := fmt.Sprintf("%s.task.%s", n.subject, task.ID)
	return n.conn.Publish(subject, taskBytes)
}

func (n *NATSClient) SubscribeToTasks(ctx context.Context, handler func(*models.Task) error) error {
	subject := fmt.Sprintf("%s.task.>", n.subject)
	
	_, err := n.conn.Subscribe(subject, func(msg *nats.Msg) {
		var task models.Task
		if err := json.Unmarshal(msg.Data, &task); err != nil {
			return
		}
		
		if err := handler(&task); err != nil {
			return
		}
	})
	
	return err
}

func (n *NATSClient) SendJobResult(ctx context.Context, job *models.Job) error {
	jobBytes, err := json.Marshal(job)
	if err != nil {
		return fmt.Errorf("failed to marshal job: %w", err)
	}

	subject := fmt.Sprintf("%s.result.%s", n.subject, job.ID)
	return n.conn.Publish(subject, jobBytes)
}

func (n *NATSClient) SubscribeToJobResults(ctx context.Context, handler func(*models.Job) error) error {
	subject := fmt.Sprintf("%s.result.>", n.subject)
	
	_, err := n.conn.Subscribe(subject, func(msg *nats.Msg) {
		var job models.Job
		if err := json.Unmarshal(msg.Data, &job); err != nil {
			return
		}
		
		if err := handler(&job); err != nil {
			return
		}
	})
	
	return err
}

func (n *NATSClient) RequestReply(ctx context.Context, subject string, data []byte, timeout time.Duration) ([]byte, error) {
	msg, err := n.conn.RequestWithContext(ctx, subject, data)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}
	return msg.Data, nil
}

func (n *NATSClient) Close() error {
	n.conn.Close()
	return nil
}