package logging

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/sirupsen/logrus"
	"distributed-scheduler/internal/config"
)

type Logger struct {
	*logrus.Logger
	component string
}

type Fields map[string]interface{}

func NewLogger(cfg *config.LoggingConfig, component string) *Logger {
	logger := logrus.New()
	
	switch cfg.Level {
	case "debug":
		logger.SetLevel(logrus.DebugLevel)
	case "info":
		logger.SetLevel(logrus.InfoLevel)
	case "warn":
		logger.SetLevel(logrus.WarnLevel)
	case "error":
		logger.SetLevel(logrus.ErrorLevel)
	default:
		logger.SetLevel(logrus.InfoLevel)
	}

	switch cfg.Format {
	case "json":
		logger.SetFormatter(&logrus.JSONFormatter{
			TimestampFormat: time.RFC3339,
		})
	default:
		logger.SetFormatter(&logrus.TextFormatter{
			FullTimestamp:   true,
			TimestampFormat: time.RFC3339,
		})
	}

	logger.SetOutput(os.Stdout)

	return &Logger{
		Logger:    logger,
		component: component,
	}
}

func (l *Logger) WithFields(fields Fields) *logrus.Entry {
	fields["component"] = l.component
	return l.Logger.WithFields(logrus.Fields(fields))
}

func (l *Logger) WithContext(ctx context.Context) *logrus.Entry {
	entry := l.Logger.WithContext(ctx)
	return entry.WithField("component", l.component)
}

func (l *Logger) WithTaskID(taskID string) *logrus.Entry {
	return l.WithFields(Fields{"task_id": taskID})
}

func (l *Logger) WithJobID(jobID string) *logrus.Entry {
	return l.WithFields(Fields{"job_id": jobID})
}

func (l *Logger) WithWorkerID(workerID string) *logrus.Entry {
	return l.WithFields(Fields{"worker_id": workerID})
}

func (l *Logger) WithError(err error) *logrus.Entry {
	return l.WithFields(Fields{"error": err.Error()})
}

func (l *Logger) InfoTask(taskID, message string, fields ...Fields) {
	entry := l.WithTaskID(taskID)
	if len(fields) > 0 {
		entry = entry.WithFields(logrus.Fields(fields[0]))
	}
	entry.Info(message)
}

func (l *Logger) ErrorTask(taskID, message string, err error, fields ...Fields) {
	entry := l.WithTaskID(taskID).WithError(err)
	if len(fields) > 0 {
		entry = entry.WithFields(logrus.Fields(fields[0]))
	}
	entry.Error(message)
}

func (l *Logger) InfoJob(jobID, message string, fields ...Fields) {
	entry := l.WithJobID(jobID)
	if len(fields) > 0 {
		entry = entry.WithFields(logrus.Fields(fields[0]))
	}
	entry.Info(message)
}

func (l *Logger) ErrorJob(jobID, message string, err error, fields ...Fields) {
	entry := l.WithJobID(jobID).WithError(err)
	if len(fields) > 0 {
		entry = entry.WithFields(logrus.Fields(fields[0]))
	}
	entry.Error(message)
}

func (l *Logger) InfoWorker(workerID, message string, fields ...Fields) {
	entry := l.WithWorkerID(workerID)
	if len(fields) > 0 {
		entry = entry.WithFields(logrus.Fields(fields[0]))
	}
	entry.Info(message)
}

func (l *Logger) ErrorWorker(workerID, message string, err error, fields ...Fields) {
	entry := l.WithWorkerID(workerID).WithError(err)
	if len(fields) > 0 {
		entry = entry.WithFields(logrus.Fields(fields[0]))
	}
	entry.Error(message)
}

func (l *Logger) LogLeaderElection(nodeID string, isLeader bool) {
	l.WithFields(Fields{
		"node_id":   nodeID,
		"is_leader": isLeader,
		"event":     "leader_election",
	}).Info("Leader election result")
}

func (l *Logger) LogTaskScheduled(taskID, schedule string, nextRun time.Time) {
	l.WithFields(Fields{
		"task_id":  taskID,
		"schedule": schedule,
		"next_run": nextRun.Format(time.RFC3339),
		"event":    "task_scheduled",
	}).Info("Task scheduled")
}

func (l *Logger) LogTaskExecutionStart(taskID, jobID, workerID string) {
	l.WithFields(Fields{
		"task_id":   taskID,
		"job_id":    jobID,
		"worker_id": workerID,
		"event":     "task_execution_start",
	}).Info("Task execution started")
}

func (l *Logger) LogTaskExecutionEnd(taskID, jobID, workerID string, success bool, duration time.Duration) {
	l.WithFields(Fields{
		"task_id":   taskID,
		"job_id":    jobID,
		"worker_id": workerID,
		"success":   success,
		"duration":  duration.String(),
		"event":     "task_execution_end",
	}).Info("Task execution completed")
}

func (l *Logger) LogDLQEntry(taskID, jobID, reason string, attempts int) {
	l.WithFields(Fields{
		"task_id":  taskID,
		"job_id":   jobID,
		"reason":   reason,
		"attempts": attempts,
		"event":    "dlq_entry",
	}).Warn("Task added to dead letter queue")
}

func (l *Logger) LogKafkaMessage(msgType, status string, size int) {
	l.WithFields(Fields{
		"message_type": msgType,
		"status":       status,
		"size_bytes":   size,
		"event":        "kafka_message",
	}).Debug("Kafka message processed")
}

func (l *Logger) LogNATSMessage(subject, status string, size int) {
	l.WithFields(Fields{
		"subject":    subject,
		"status":     status,
		"size_bytes": size,
		"event":      "nats_message",
	}).Debug("NATS message processed")
}

func (l *Logger) LogETCDOperation(operation, key, status string, duration time.Duration) {
	l.WithFields(Fields{
		"operation": operation,
		"key":       key,
		"status":    status,
		"duration":  duration.String(),
		"event":     "etcd_operation",
	}).Debug("etcd operation completed")
}

func (l *Logger) LogConfigLoad(source string, success bool) {
	l.WithFields(Fields{
		"source":  source,
		"success": success,
		"event":   "config_load",
	}).Info("Configuration loaded")
}

func (l *Logger) LogSystemMetrics(cpuUsage, memoryUsage float64, goroutines int) {
	l.WithFields(Fields{
		"cpu_usage_percent":    cpuUsage,
		"memory_usage_percent": memoryUsage,
		"goroutines":           goroutines,
		"event":                "system_metrics",
	}).Debug("System metrics collected")
}

func (l *Logger) Audit(action, resource, userID string, success bool, details Fields) {
	auditFields := Fields{
		"action":    action,
		"resource":  resource,
		"user_id":   userID,
		"success":   success,
		"timestamp": time.Now().Unix(),
		"event":     "audit",
	}
	
	for k, v := range details {
		auditFields[k] = v
	}
	
	l.WithFields(auditFields).Info(fmt.Sprintf("Audit: %s %s", action, resource))
}