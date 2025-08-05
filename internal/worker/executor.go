package worker

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"time"

	"distributed-scheduler/internal/config"
	"distributed-scheduler/internal/messaging"
	"distributed-scheduler/internal/models"
)

type Executor struct {
	config     *config.Config
	kafka      *messaging.KafkaClient
	nats       *messaging.NATSClient
	workerID   string
	ctx        context.Context
	cancel     context.CancelFunc
	maxRetries int
}

func NewExecutor(cfg *config.Config, workerID string, maxRetries int) (*Executor, error) {
	kafkaClient := messaging.NewKafkaClient(cfg.Kafka.Brokers, cfg.Kafka.Topic, cfg.Kafka.GroupID)

	natsClient, err := messaging.NewNATSClient(cfg.NATS.URL, cfg.NATS.Subject)
	if err != nil {
		return nil, fmt.Errorf("failed to create nats client: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &Executor{
		config:     cfg,
		kafka:      kafkaClient,
		nats:       natsClient,
		workerID:   workerID,
		ctx:        ctx,
		cancel:     cancel,
		maxRetries: maxRetries,
	}, nil
}

func (e *Executor) Start() error {
	go e.consumeKafkaTasks()
	go e.consumeNATSTasks()
	return nil
}

func (e *Executor) Stop() error {
	e.cancel()
	e.kafka.Close()
	e.nats.Close()
	return nil
}

func (e *Executor) consumeKafkaTasks() {
	for {
		select {
		case <-e.ctx.Done():
			return
		default:
			task, err := e.kafka.ReceiveTask(e.ctx)
			if err != nil {
				time.Sleep(time.Second)
				continue
			}
			
			go e.executeTask(task)
		}
	}
}

func (e *Executor) consumeNATSTasks() {
	e.nats.SubscribeToTasks(e.ctx, func(task *models.Task) error {
		go e.executeTask(task)
		return nil
	})
}

func (e *Executor) executeTask(task *models.Task) {
	job := &models.Job{
		ID:        fmt.Sprintf("%s-%d", task.ID, time.Now().Unix()),
		TaskID:    task.ID,
		Status:    models.TaskStatusRunning,
		StartedAt: &[]time.Time{time.Now()}[0],
		WorkerID:  e.workerID,
	}

	result := e.executeWithRetry(task, 0)
	
	job.CompletedAt = &[]time.Time{time.Now()}[0]
	job.Status = result.Status
	job.Output = result.Output
	job.Error = result.Error

	e.sendJobResult(job)
}

func (e *Executor) executeWithRetry(task *models.Task, attempt int) *ExecutionResult {
	if attempt > e.maxRetries {
		return &ExecutionResult{
			Status: models.TaskStatusFailed,
			Error:  fmt.Sprintf("max retries (%d) exceeded", e.maxRetries),
		}
	}

	result := e.runCommand(task)
	
	if result.Status == models.TaskStatusFailed && attempt < e.maxRetries {
		delay := time.Duration(attempt+1) * time.Second
		time.Sleep(delay)
		return e.executeWithRetry(task, attempt+1)
	}

	return result
}

func (e *Executor) runCommand(task *models.Task) *ExecutionResult {
	ctx := e.ctx
	if task.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(e.ctx, task.Timeout)
		defer cancel()
	}

	cmd := exec.CommandContext(ctx, task.Command, task.Args...)
	
	if task.Environment != nil {
		env := os.Environ()
		for key, value := range task.Environment {
			env = append(env, fmt.Sprintf("%s=%s", key, value))
		}
		cmd.Env = env
	}

	output, err := cmd.CombinedOutput()
	
	result := &ExecutionResult{
		Output: string(output),
	}

	if err != nil {
		result.Status = models.TaskStatusFailed
		result.Error = err.Error()
	} else {
		result.Status = models.TaskStatusCompleted
	}

	return result
}

func (e *Executor) sendJobResult(job *models.Job) {
	if err := e.kafka.SendJobResult(e.ctx, job); err != nil {
		e.nats.SendJobResult(e.ctx, job)
	}
}

type ExecutionResult struct {
	Status models.TaskStatus
	Output string
	Error  string
}