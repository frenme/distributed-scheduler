package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"distributed-scheduler/internal/config"
	"distributed-scheduler/internal/consensus"
	"distributed-scheduler/internal/models"
)

type DeadLetterQueue struct {
	etcd     *consensus.ETCDClient
	config   *config.Config
	mu       sync.RWMutex
	ctx      context.Context
	cancel   context.CancelFunc
}

type DLQEntry struct {
	ID          string                 `json:"id"`
	TaskID      string                 `json:"task_id"`
	JobID       string                 `json:"job_id"`
	FailedAt    time.Time              `json:"failed_at"`
	Attempts    int                    `json:"attempts"`
	LastError   string                 `json:"last_error"`
	Task        *models.Task           `json:"task"`
	RetryAfter  *time.Time             `json:"retry_after"`
	Metadata    map[string]interface{} `json:"metadata"`
}

func NewDeadLetterQueue(cfg *config.Config, etcd *consensus.ETCDClient) *DeadLetterQueue {
	ctx, cancel := context.WithCancel(context.Background())
	
	return &DeadLetterQueue{
		etcd:   etcd,
		config: cfg,
		ctx:    ctx,
		cancel: cancel,
	}
}

func (dlq *DeadLetterQueue) Start() error {
	go dlq.processRetries()
	return nil
}

func (dlq *DeadLetterQueue) Stop() error {
	dlq.cancel()
	return nil
}

func (dlq *DeadLetterQueue) AddFailedTask(task *models.Task, job *models.Job, lastError string) error {
	dlq.mu.Lock()
	defer dlq.mu.Unlock()

	entryID := fmt.Sprintf("dlq-%s-%d", task.ID, time.Now().Unix())
	
	entry := &DLQEntry{
		ID:        entryID,
		TaskID:    task.ID,
		JobID:     job.ID,
		FailedAt:  time.Now(),
		Attempts:  task.RetryCount,
		LastError: lastError,
		Task:      task,
		Metadata: map[string]interface{}{
			"worker_id": job.WorkerID,
			"duration": func() interface{} {
				if job.StartedAt != nil && job.CompletedAt != nil {
					return job.CompletedAt.Sub(*job.StartedAt).String()
				}
				return nil
			}(),
		},
	}

	if task.RetryCount < task.MaxRetries {
		retryDelay := dlq.calculateRetryDelay(task.RetryCount)
		retryAfter := time.Now().Add(retryDelay)
		entry.RetryAfter = &retryAfter
	}

	entryJSON, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("failed to marshal DLQ entry: %w", err)
	}

	key := fmt.Sprintf("/scheduler/dlq/%s", entryID)
	return dlq.etcd.Put(dlq.ctx, key, string(entryJSON))
}

func (dlq *DeadLetterQueue) calculateRetryDelay(attempts int) time.Duration {
	baseDelay := 30 * time.Second
	maxDelay := 30 * time.Minute
	
	delay := baseDelay * time.Duration(1<<uint(attempts))
	if delay > maxDelay {
		delay = maxDelay
	}
	
	return delay
}

func (dlq *DeadLetterQueue) processRetries() {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-dlq.ctx.Done():
			return
		case <-ticker.C:
			dlq.checkRetries()
		}
	}
}

func (dlq *DeadLetterQueue) checkRetries() {
	ctx, cancel := context.WithTimeout(dlq.ctx, 30*time.Second)
	defer cancel()
	
	resp, err := dlq.etcd.Get(ctx, "/scheduler/dlq/")
	if err != nil {
		return
	}

	now := time.Now()
	
	for _, kv := range resp.Kvs {
		var entry DLQEntry
		if err := json.Unmarshal(kv.Value, &entry); err != nil {
			continue
		}

		if entry.RetryAfter != nil && entry.RetryAfter.Before(now) {
			dlq.retryTask(&entry)
		}
	}
}

func (dlq *DeadLetterQueue) retryTask(entry *DLQEntry) {
	entry.Task.RetryCount++
	entry.Task.Status = models.TaskStatusRetrying

	key := fmt.Sprintf("/scheduler/dlq/%s", entry.ID)
	dlq.etcd.Delete(dlq.ctx, key)
}

func (dlq *DeadLetterQueue) GetFailedTasks(limit int) ([]*DLQEntry, error) {
	resp, err := dlq.etcd.Get(dlq.ctx, "/scheduler/dlq/")
	if err != nil {
		return nil, err
	}

	var entries []*DLQEntry
	for _, kv := range resp.Kvs {
		var entry DLQEntry
		if err := json.Unmarshal(kv.Value, &entry); err != nil {
			continue
		}
		entries = append(entries, &entry)
		
		if len(entries) >= limit {
			break
		}
	}

	return entries, nil
}

func (dlq *DeadLetterQueue) RemoveFromDLQ(entryID string) error {
	key := fmt.Sprintf("/scheduler/dlq/%s", entryID)
	return dlq.etcd.Delete(dlq.ctx, key)
}

func (dlq *DeadLetterQueue) GetDLQStats() (*DLQStats, error) {
	resp, err := dlq.etcd.Get(dlq.ctx, "/scheduler/dlq/")
	if err != nil {
		return nil, err
	}

	stats := &DLQStats{
		TotalEntries: len(resp.Kvs),
		RetryableEntries: 0,
		PermanentFailures: 0,
		ByTaskID: make(map[string]int),
	}

	now := time.Now()
	
	for _, kv := range resp.Kvs {
		var entry DLQEntry
		if err := json.Unmarshal(kv.Value, &entry); err != nil {
			continue
		}

		stats.ByTaskID[entry.TaskID]++
		
		if entry.RetryAfter != nil && entry.RetryAfter.After(now) {
			stats.RetryableEntries++
		} else if entry.Attempts >= entry.Task.MaxRetries {
			stats.PermanentFailures++
		}
	}

	return stats, nil
}

type DLQStats struct {
	TotalEntries      int            `json:"total_entries"`
	RetryableEntries  int            `json:"retryable_entries"`
	PermanentFailures int            `json:"permanent_failures"`
	ByTaskID          map[string]int `json:"by_task_id"`
}