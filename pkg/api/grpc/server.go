package grpc

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/durationpb"
	
	"distributed-scheduler/internal/models"
	"distributed-scheduler/internal/scheduler"
	"distributed-scheduler/internal/worker"
)

type Server struct {
	UnimplementedSchedulerServiceServer
	scheduler *scheduler.Scheduler
	dlq       *worker.DeadLetterQueue
}

func NewServer(s *scheduler.Scheduler, dlq *worker.DeadLetterQueue) *Server {
	return &Server{
		scheduler: s,
		dlq:       dlq,
	}
}

func (s *Server) CreateTask(ctx context.Context, req *CreateTaskRequest) (*CreateTaskResponse, error) {
	task := protoToTask(req.Task)
	
	if task.ID == "" {
		task.ID = fmt.Sprintf("task-%d", time.Now().Unix())
	}

	if err := s.scheduler.AddTask(task); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to create task: %v", err)
	}

	return &CreateTaskResponse{
		Task: taskToProto(task),
	}, nil
}

func (s *Server) GetTask(ctx context.Context, req *GetTaskRequest) (*GetTaskResponse, error) {
	task, err := s.scheduler.GetTask(req.Id)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "task not found: %v", err)
	}

	return &GetTaskResponse{
		Task: taskToProto(task),
	}, nil
}

func (s *Server) ListTasks(ctx context.Context, req *ListTasksRequest) (*ListTasksResponse, error) {
	tasks := s.scheduler.ListTasks()
	
	protoTasks := make([]*Task, len(tasks))
	for i, task := range tasks {
		protoTasks[i] = taskToProto(task)
	}

	return &ListTasksResponse{
		Tasks:      protoTasks,
		TotalCount: int32(len(tasks)),
	}, nil
}

func (s *Server) UpdateTask(ctx context.Context, req *UpdateTaskRequest) (*UpdateTaskResponse, error) {
	task := protoToTask(req.Task)
	task.ID = req.Id

	if err := s.scheduler.RemoveTask(req.Id); err != nil {
		return nil, status.Errorf(codes.NotFound, "task not found: %v", err)
	}

	if err := s.scheduler.AddTask(task); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to update task: %v", err)
	}

	return &UpdateTaskResponse{
		Task: taskToProto(task),
	}, nil
}

func (s *Server) DeleteTask(ctx context.Context, req *DeleteTaskRequest) (*DeleteTaskResponse, error) {
	if err := s.scheduler.RemoveTask(req.Id); err != nil {
		return nil, status.Errorf(codes.NotFound, "task not found: %v", err)
	}

	return &DeleteTaskResponse{}, nil
}

func (s *Server) GetDLQStats(ctx context.Context, req *GetDLQStatsRequest) (*GetDLQStatsResponse, error) {
	stats, err := s.dlq.GetDLQStats()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to get DLQ stats: %v", err)
	}

	protoStats := &DLQStats{
		TotalEntries:      int32(stats.TotalEntries),
		RetryableEntries:  int32(stats.RetryableEntries),
		PermanentFailures: int32(stats.PermanentFailures),
		ByTaskId:          make(map[string]int32),
	}

	for taskID, count := range stats.ByTaskID {
		protoStats.ByTaskId[taskID] = int32(count)
	}

	return &GetDLQStatsResponse{
		Stats: protoStats,
	}, nil
}

func (s *Server) GetDLQEntries(ctx context.Context, req *GetDLQEntriesRequest) (*GetDLQEntriesResponse, error) {
	limit := int(req.Limit)
	if limit <= 0 {
		limit = 50
	}

	entries, err := s.dlq.GetFailedTasks(limit)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to get DLQ entries: %v", err)
	}

	protoEntries := make([]*DLQEntry, len(entries))
	for i, entry := range entries {
		protoEntries[i] = dlqEntryToProto(entry)
	}

	return &GetDLQEntriesResponse{
		Entries:    protoEntries,
		TotalCount: int32(len(entries)),
	}, nil
}

func (s *Server) RemoveDLQEntry(ctx context.Context, req *RemoveDLQEntryRequest) (*RemoveDLQEntryResponse, error) {
	if err := s.dlq.RemoveFromDLQ(req.Id); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to remove DLQ entry: %v", err)
	}

	return &RemoveDLQEntryResponse{}, nil
}

func (s *Server) HealthCheck(ctx context.Context, req *HealthCheckRequest) (*HealthCheckResponse, error) {
	return &HealthCheckResponse{
		Status:    "healthy",
		Timestamp: timestamppb.Now(),
	}, nil
}

func taskToProto(task *models.Task) *Task {
	protoTask := &Task{
		Id:         task.ID,
		Name:       task.Name,
		Command:    task.Command,
		Args:       task.Args,
		Schedule:   task.Schedule,
		Status:     taskStatusToProto(task.Status),
		CreatedAt:  timestamppb.New(task.CreatedAt),
		UpdatedAt:  timestamppb.New(task.UpdatedAt),
		RetryCount: int32(task.RetryCount),
		MaxRetries: int32(task.MaxRetries),
		Environment: task.Environment,
	}

	if task.NextRun != nil {
		protoTask.NextRun = timestamppb.New(*task.NextRun)
	}

	if task.LastRun != nil {
		protoTask.LastRun = timestamppb.New(*task.LastRun)
	}

	if task.Timeout > 0 {
		protoTask.Timeout = durationpb.New(task.Timeout)
	}

	return protoTask
}

func protoToTask(protoTask *Task) *models.Task {
	task := &models.Task{
		ID:          protoTask.Id,
		Name:        protoTask.Name,
		Command:     protoTask.Command,
		Args:        protoTask.Args,
		Schedule:    protoTask.Schedule,
		Status:      protoToTaskStatus(protoTask.Status),
		RetryCount:  int(protoTask.RetryCount),
		MaxRetries:  int(protoTask.MaxRetries),
		Environment: protoTask.Environment,
	}

	if protoTask.CreatedAt != nil {
		task.CreatedAt = protoTask.CreatedAt.AsTime()
	}

	if protoTask.UpdatedAt != nil {
		task.UpdatedAt = protoTask.UpdatedAt.AsTime()
	}

	if protoTask.NextRun != nil {
		nextRun := protoTask.NextRun.AsTime()
		task.NextRun = &nextRun
	}

	if protoTask.LastRun != nil {
		lastRun := protoTask.LastRun.AsTime()
		task.LastRun = &lastRun
	}

	if protoTask.Timeout != nil {
		task.Timeout = protoTask.Timeout.AsDuration()
	}

	return task
}

func taskStatusToProto(status models.TaskStatus) TaskStatus {
	switch status {
	case models.TaskStatusPending:
		return TaskStatus_TASK_STATUS_PENDING
	case models.TaskStatusRunning:
		return TaskStatus_TASK_STATUS_RUNNING
	case models.TaskStatusCompleted:
		return TaskStatus_TASK_STATUS_COMPLETED
	case models.TaskStatusFailed:
		return TaskStatus_TASK_STATUS_FAILED
	case models.TaskStatusRetrying:
		return TaskStatus_TASK_STATUS_RETRYING
	default:
		return TaskStatus_TASK_STATUS_UNSPECIFIED
	}
}

func protoToTaskStatus(status TaskStatus) models.TaskStatus {
	switch status {
	case TaskStatus_TASK_STATUS_PENDING:
		return models.TaskStatusPending
	case TaskStatus_TASK_STATUS_RUNNING:
		return models.TaskStatusRunning
	case TaskStatus_TASK_STATUS_COMPLETED:
		return models.TaskStatusCompleted
	case TaskStatus_TASK_STATUS_FAILED:
		return models.TaskStatusFailed
	case TaskStatus_TASK_STATUS_RETRYING:
		return models.TaskStatusRetrying
	default:
		return models.TaskStatusPending
	}
}

func dlqEntryToProto(entry *worker.DLQEntry) *DLQEntry {
	protoEntry := &DLQEntry{
		Id:        entry.ID,
		TaskId:    entry.TaskID,
		JobId:     entry.JobID,
		FailedAt:  timestamppb.New(entry.FailedAt),
		Attempts:  int32(entry.Attempts),
		LastError: entry.LastError,
		Task:      taskToProto(entry.Task),
	}

	if entry.RetryAfter != nil {
		protoEntry.RetryAfter = timestamppb.New(*entry.RetryAfter)
	}

	return protoEntry
}