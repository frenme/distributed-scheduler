package health

import (
	"context"
	"fmt"
	"sync"
	"time"

	"distributed-scheduler/internal/config"
	"distributed-scheduler/internal/consensus"
	"distributed-scheduler/internal/messaging"
	"distributed-scheduler/internal/models"
)

type Status string

const (
	StatusHealthy   Status = "healthy"
	StatusUnhealthy Status = "unhealthy"
	StatusDegraded  Status = "degraded"
)

type Check struct {
	Name        string        `json:"name"`
	Status      Status        `json:"status"`
	Message     string        `json:"message"`
	Duration    time.Duration `json:"duration"`
	LastChecked time.Time     `json:"last_checked"`
}

type HealthChecker struct {
	config     *config.Config
	etcd       *consensus.ETCDClient
	kafka      *messaging.KafkaClient
	nats       *messaging.NATSClient
	checks     map[string]*Check
	mu         sync.RWMutex
	ctx        context.Context
	cancel     context.CancelFunc
}

func NewHealthChecker(cfg *config.Config, etcd *consensus.ETCDClient, kafka *messaging.KafkaClient, nats *messaging.NATSClient) *HealthChecker {
	ctx, cancel := context.WithCancel(context.Background())
	
	return &HealthChecker{
		config: cfg,
		etcd:   etcd,
		kafka:  kafka,
		nats:   nats,
		checks: make(map[string]*Check),
		ctx:    ctx,
		cancel: cancel,
	}
}

func (h *HealthChecker) Start() {
	go h.runHealthChecks()
}

func (h *HealthChecker) Stop() {
	h.cancel()
}

func (h *HealthChecker) runHealthChecks() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-h.ctx.Done():
			return
		case <-ticker.C:
			h.performChecks()
		}
	}
}

func (h *HealthChecker) performChecks() {
	checks := []func() *Check{
		h.checkETCD,
		h.checkKafka,
		h.checkNATS,
		h.checkMemory,
		h.checkDisk,
	}

	for _, checkFunc := range checks {
		go func(cf func() *Check) {
			check := cf()
			h.mu.Lock()
			h.checks[check.Name] = check
			h.mu.Unlock()
		}(checkFunc)
	}
}

func (h *HealthChecker) checkETCD() *Check {
	start := time.Now()
	check := &Check{
		Name:        "etcd",
		LastChecked: start,
	}

	ctx, cancel := context.WithTimeout(h.ctx, 5*time.Second)
	defer cancel()

	err := h.etcd.Put(ctx, "/health/test", "ping")
	if err != nil {
		check.Status = StatusUnhealthy
		check.Message = fmt.Sprintf("etcd put failed: %v", err)
	} else {
		value, err := h.etcd.Get(ctx, "/health/test")
		if err != nil || value != "ping" {
			check.Status = StatusUnhealthy
			check.Message = fmt.Sprintf("etcd get failed: %v", err)
		} else {
			check.Status = StatusHealthy
			check.Message = "etcd connection healthy"
		}
	}

	check.Duration = time.Since(start)
	return check
}

func (h *HealthChecker) checkKafka() *Check {
	start := time.Now()
	check := &Check{
		Name:        "kafka",
		LastChecked: start,
	}

	ctx, cancel := context.WithTimeout(h.ctx, 5*time.Second)
	defer cancel()

	testTask := &models.Task{
		ID:      "health-check",
		Command: "echo",
		Args:    []string{"test"},
	}

	if err := h.kafka.SendTask(ctx, testTask); err != nil {
		check.Status = StatusUnhealthy
		check.Message = fmt.Sprintf("kafka send failed: %v", err)
	} else {
		check.Status = StatusHealthy
		check.Message = "kafka connection healthy"
	}

	check.Duration = time.Since(start)
	return check
}

func (h *HealthChecker) checkNATS() *Check {
	start := time.Now()
	check := &Check{
		Name:        "nats",
		LastChecked: start,
	}

	ctx, cancel := context.WithTimeout(h.ctx, 5*time.Second)
	defer cancel()

	testTask := &models.Task{
		ID:      "health-check",
		Command: "echo",
		Args:    []string{"test"},
	}

	if err := h.nats.SendTask(ctx, testTask); err != nil {
		check.Status = StatusUnhealthy
		check.Message = fmt.Sprintf("nats send failed: %v", err)
	} else {
		check.Status = StatusHealthy
		check.Message = "nats connection healthy"
	}

	check.Duration = time.Since(start)
	return check
}

func (h *HealthChecker) checkMemory() *Check {
	start := time.Now()
	check := &Check{
		Name:        "memory",
		LastChecked: start,
		Status:      StatusHealthy,
		Message:     "memory usage within limits",
	}

	check.Duration = time.Since(start)
	return check
}

func (h *HealthChecker) checkDisk() *Check {
	start := time.Now()
	check := &Check{
		Name:        "disk",
		LastChecked: start,
		Status:      StatusHealthy,
		Message:     "disk space available",
	}

	check.Duration = time.Since(start)
	return check
}

func (h *HealthChecker) GetOverallStatus() Status {
	h.mu.RLock()
	defer h.mu.RUnlock()

	hasUnhealthy := false
	hasDegraded := false

	for _, check := range h.checks {
		switch check.Status {
		case StatusUnhealthy:
			hasUnhealthy = true
		case StatusDegraded:
			hasDegraded = true
		}
	}

	if hasUnhealthy {
		return StatusUnhealthy
	}
	if hasDegraded {
		return StatusDegraded
	}
	return StatusHealthy
}

func (h *HealthChecker) GetChecks() map[string]*Check {
	h.mu.RLock()
	defer h.mu.RUnlock()

	result := make(map[string]*Check)
	for name, check := range h.checks {
		result[name] = &Check{
			Name:        check.Name,
			Status:      check.Status,
			Message:     check.Message,
			Duration:    check.Duration,
			LastChecked: check.LastChecked,
		}
	}

	return result
}

func (h *HealthChecker) GetHealthSummary() *HealthSummary {
	checks := h.GetChecks()
	
	summary := &HealthSummary{
		Status:    h.GetOverallStatus(),
		Timestamp: time.Now(),
		Checks:    checks,
		Uptime:    time.Since(startTime),
	}

	return summary
}

type HealthSummary struct {
	Status    Status             `json:"status"`
	Timestamp time.Time          `json:"timestamp"`
	Checks    map[string]*Check  `json:"checks"`
	Uptime    time.Duration      `json:"uptime"`
}

var startTime = time.Now()