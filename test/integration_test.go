package test

import (
	"testing"
	"time"

	"distributed-scheduler/internal/config"
	"distributed-scheduler/internal/scheduler"
	"distributed-scheduler/internal/models"
	"distributed-scheduler/internal/cron"
	"distributed-scheduler/internal/health"
)

func TestSchedulerIntegration(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.ETCD.Endpoints = []string{"localhost:2379"}
	cfg.Kafka.Brokers = []string{"localhost:9092"}
	cfg.NATS.URL = "nats://localhost:4222"

	sched, err := scheduler.New(cfg, "test-scheduler")
	if err != nil {
		t.Fatalf("Failed to create scheduler: %v", err)
	}

	if err := sched.Start(); err != nil {
		t.Fatalf("Failed to start scheduler: %v", err)
	}
	defer sched.Stop()

	task := &models.Task{
		ID:         "test-task-1",
		Name:       "Test Task",
		Command:    "echo",
		Args:       []string{"hello", "world"},
		Schedule:   "*/5 * * * *",
		MaxRetries: 3,
		Timeout:    30 * time.Second,
	}

	if err := sched.AddTask(task); err != nil {
		t.Fatalf("Failed to add task: %v", err)
	}

	retrievedTask, err := sched.GetTask("test-task-1")
	if err != nil {
		t.Fatalf("Failed to get task: %v", err)
	}

	if retrievedTask.ID != task.ID {
		t.Errorf("Expected task ID %s, got %s", task.ID, retrievedTask.ID)
	}

	if retrievedTask.Command != task.Command {
		t.Errorf("Expected command %s, got %s", task.Command, retrievedTask.Command)
	}

	tasks := sched.ListTasks()
	if len(tasks) == 0 {
		t.Error("Expected at least one task in list")
	}

	if err := sched.RemoveTask("test-task-1"); err != nil {
		t.Fatalf("Failed to remove task: %v", err)
	}

	_, err = sched.GetTask("test-task-1")
	if err == nil {
		t.Error("Expected error when getting removed task")
	}
}

func TestCronParser(t *testing.T) {
	parser := cron.NewParser()

	testCases := []struct {
		expression string
		valid      bool
	}{
		{"0 0 * * *", true},
		{"*/5 * * * *", true},
		{"0 9-17 * * 1-5", true},
		{"invalid", false},
		{"60 * * * *", false},
	}

	for _, tc := range testCases {
		_, err := parser.Parse(tc.expression)
		if tc.valid && err != nil {
			t.Errorf("Expected %s to be valid, got error: %v", tc.expression, err)
		}
		if !tc.valid && err == nil {
			t.Errorf("Expected %s to be invalid, got no error", tc.expression)
		}
	}
}

func TestHealthChecks(t *testing.T) {
	cfg := config.DefaultConfig()
	
	checker := health.NewHealthChecker(cfg, nil, nil, nil)
	checker.Start()
	defer checker.Stop()

	time.Sleep(2 * time.Second)

	summary := checker.GetHealthSummary()
	if summary.Status == "" {
		t.Error("Expected health status to be set")
	}

	checks := checker.GetChecks()
	if len(checks) == 0 {
		t.Error("Expected health checks to be performed")
	}
}