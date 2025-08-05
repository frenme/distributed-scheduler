package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/clientv3"
	"distributed-scheduler/internal/config"
	"distributed-scheduler/internal/consensus"
	"distributed-scheduler/internal/cron"
	"distributed-scheduler/internal/messaging"
	"distributed-scheduler/internal/models"
)

type Scheduler struct {
	config    *config.Config
	etcd      *consensus.ETCDClient
	leader    *consensus.LeaderElection
	kafka     *messaging.KafkaClient
	nats      *messaging.NATSClient
	parser    *cron.Parser
	tasks     map[string]*models.Task
	schedules map[string]*models.Schedule
	mu        sync.RWMutex
	ctx       context.Context
	cancel    context.CancelFunc
	isLeader  bool
	nodeID    string
}

func New(cfg *config.Config, nodeID string) (*Scheduler, error) {
	etcdClient, err := consensus.NewETCDClient(cfg.ETCD.Endpoints, cfg.ETCD.DialTimeout)
	if err != nil {
		return nil, fmt.Errorf("failed to create etcd client: %w", err)
	}

	leaderElection := consensus.NewLeaderElection(etcdClient, "/scheduler/leader", nodeID)

	kafkaClient := messaging.NewKafkaClient(cfg.Kafka.Brokers, cfg.Kafka.Topic, cfg.Kafka.GroupID)

	natsClient, err := messaging.NewNATSClient(cfg.NATS.URL, cfg.NATS.Subject)
	if err != nil {
		return nil, fmt.Errorf("failed to create nats client: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &Scheduler{
		config:    cfg,
		etcd:      etcdClient,
		leader:    leaderElection,
		kafka:     kafkaClient,
		nats:      natsClient,
		parser:    cron.NewParser(),
		tasks:     make(map[string]*models.Task),
		schedules: make(map[string]*models.Schedule),
		ctx:       ctx,
		cancel:    cancel,
		nodeID:    nodeID,
	}, nil
}

func (s *Scheduler) Start() error {
	go s.runLeaderElection()
	go s.watchSchedules()
	return nil
}

func (s *Scheduler) Stop() error {
	s.cancel()
	
	if s.isLeader {
		s.leader.Resign(context.Background())
	}
	
	s.etcd.Close()
	s.kafka.Close()
	s.nats.Close()
	
	return nil
}

func (s *Scheduler) runLeaderElection() {
	for {
		select {
		case <-s.ctx.Done():
			return
		default:
			err := s.leader.Campaign(s.ctx)
			if err != nil {
				time.Sleep(5 * time.Second)
				continue
			}
			
			s.mu.Lock()
			s.isLeader = true
			s.mu.Unlock()
			
			go s.runScheduler()
			
			for resp := range s.leader.Observe(s.ctx) {
				if len(resp.Kvs) == 0 || string(resp.Kvs[0].Value) != s.nodeID {
					s.mu.Lock()
					s.isLeader = false
					s.mu.Unlock()
					break
				}
			}
		}
	}
}

func (s *Scheduler) runScheduler() {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			if !s.isLeader {
				return
			}
			s.checkScheduledTasks()
		}
	}
}

func (s *Scheduler) checkScheduledTasks() {
	s.mu.RLock()
	defer s.mu.RUnlock()

	now := time.Now()
	
	for _, task := range s.tasks {
		if task.NextRun != nil && task.NextRun.Before(now) {
			go s.executeTask(task)
			s.updateNextRun(task)
		}
	}
}

func (s *Scheduler) executeTask(task *models.Task) {
	job := &models.Job{
		ID:      fmt.Sprintf("%s-%d", task.ID, time.Now().Unix()),
		TaskID:  task.ID,
		Status:  models.TaskStatusRunning,
		StartedAt: &[]time.Time{time.Now()}[0],
	}

	task.Status = models.TaskStatusRunning
	task.LastRun = &[]time.Time{time.Now()}[0]

	if err := s.kafka.SendTask(s.ctx, task); err != nil {
		if natsErr := s.nats.SendTask(s.ctx, task); natsErr != nil {
			job.Status = models.TaskStatusFailed
			job.Error = fmt.Sprintf("failed to send task: kafka=%v, nats=%v", err, natsErr)
		}
	}
}

func (s *Scheduler) updateNextRun(task *models.Task) {
	nextRun, err := s.parser.NextExecution(task.Schedule, time.Now())
	if err != nil {
		return
	}
	
	task.NextRun = &nextRun
}

func (s *Scheduler) watchSchedules() {
	watchChan := s.etcd.Watch(s.ctx, "/scheduler/tasks/")
	
	for watchResp := range watchChan {
		for _, event := range watchResp.Events {
			switch event.Type {
			case clientv3.EventTypePut:
				s.handleTaskUpdate(string(event.Kv.Key), string(event.Kv.Value))
			case clientv3.EventTypeDelete:
				s.handleTaskDelete(string(event.Kv.Key))
			}
		}
	}
}

func (s *Scheduler) handleTaskUpdate(key, value string) {
	var task models.Task
	if err := json.Unmarshal([]byte(value), &task); err != nil {
		return
	}
	
	s.mu.Lock()
	s.tasks[task.ID] = &task
	s.mu.Unlock()
}

func (s *Scheduler) handleTaskDelete(key string) {
	taskID := strings.TrimPrefix(key, "/scheduler/tasks/")
	
	s.mu.Lock()
	delete(s.tasks, taskID)
	s.mu.Unlock()
}

func (s *Scheduler) AddTask(task *models.Task) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	nextRun, err := s.parser.NextExecution(task.Schedule, time.Now())
	if err != nil {
		return fmt.Errorf("invalid cron schedule: %w", err)
	}

	task.NextRun = &nextRun
	task.CreatedAt = time.Now()
	task.UpdatedAt = time.Now()
	task.Status = models.TaskStatusPending

	s.tasks[task.ID] = task

	key := fmt.Sprintf("/scheduler/tasks/%s", task.ID)
	taskJSON, _ := json.Marshal(task)
	return s.etcd.Put(s.ctx, key, string(taskJSON))
}

func (s *Scheduler) RemoveTask(taskID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.tasks, taskID)
	key := fmt.Sprintf("/scheduler/tasks/%s", taskID)
	return s.etcd.Delete(s.ctx, key)
}

func (s *Scheduler) GetTask(taskID string) (*models.Task, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	task, exists := s.tasks[taskID]
	if !exists {
		return nil, fmt.Errorf("task not found")
	}

	return task, nil
}

func (s *Scheduler) ListTasks() []*models.Task {
	s.mu.RLock()
	defer s.mu.RUnlock()

	tasks := make([]*models.Task, 0, len(s.tasks))
	for _, task := range s.tasks {
		tasks = append(tasks, task)
	}

	return tasks
}