package models

import (
	"time"
)

type TaskStatus string

const (
	TaskStatusPending   TaskStatus = "pending"
	TaskStatusRunning   TaskStatus = "running"
	TaskStatusCompleted TaskStatus = "completed"
	TaskStatusFailed    TaskStatus = "failed"
	TaskStatusRetrying  TaskStatus = "retrying"
)

type Task struct {
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	Command     string            `json:"command"`
	Args        []string          `json:"args"`
	Schedule    string            `json:"schedule"`
	Status      TaskStatus        `json:"status"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`
	NextRun     *time.Time        `json:"next_run"`
	LastRun     *time.Time        `json:"last_run"`
	RetryCount  int               `json:"retry_count"`
	MaxRetries  int               `json:"max_retries"`
	Timeout     time.Duration     `json:"timeout"`
	Environment map[string]string `json:"environment"`
}

type Job struct {
	ID      string    `json:"id"`
	TaskID  string    `json:"task_id"`
	Status  TaskStatus `json:"status"`
	StartedAt *time.Time `json:"started_at"`
	CompletedAt *time.Time `json:"completed_at"`
	Output  string    `json:"output"`
	Error   string    `json:"error"`
	WorkerID string   `json:"worker_id"`
}

type Schedule struct {
	TaskID   string    `json:"task_id"`
	NextRun  time.Time `json:"next_run"`
	Interval string    `json:"interval"`
}