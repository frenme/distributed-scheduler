package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"distributed-scheduler/internal/models"
)

type PrometheusMetrics struct {
	tasksTotal          *prometheus.CounterVec
	tasksActive         prometheus.Gauge
	taskExecutionTime   *prometheus.HistogramVec
	taskRetries         *prometheus.CounterVec
	dlqEntries          prometheus.Gauge
	leaderElections     prometheus.Counter
	workerConnections   prometheus.Gauge
	kafkaMessages       *prometheus.CounterVec
	natsMessages        *prometheus.CounterVec
	etcdOperations      *prometheus.CounterVec
}

func NewPrometheusMetrics() *PrometheusMetrics {
	m := &PrometheusMetrics{
		tasksTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "scheduler_tasks_total",
				Help: "Total number of tasks by status",
			},
			[]string{"status"},
		),
		tasksActive: prometheus.NewGauge(
			prometheus.GaugeOpts{
				Name: "scheduler_tasks_active",
				Help: "Number of currently active tasks",
			},
		),
		taskExecutionTime: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "scheduler_task_execution_duration_seconds",
				Help:    "Task execution duration in seconds",
				Buckets: prometheus.DefBuckets,
			},
			[]string{"task_id", "status"},
		),
		taskRetries: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "scheduler_task_retries_total",
				Help: "Total number of task retries",
			},
			[]string{"task_id"},
		),
		dlqEntries: prometheus.NewGauge(
			prometheus.GaugeOpts{
				Name: "scheduler_dlq_entries",
				Help: "Number of entries in dead letter queue",
			},
		),
		leaderElections: prometheus.NewCounter(
			prometheus.CounterOpts{
				Name: "scheduler_leader_elections_total",
				Help: "Total number of leader elections",
			},
		),
		workerConnections: prometheus.NewGauge(
			prometheus.GaugeOpts{
				Name: "scheduler_worker_connections",
				Help: "Number of connected workers",
			},
		),
		kafkaMessages: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "scheduler_kafka_messages_total",
				Help: "Total number of Kafka messages",
			},
			[]string{"type", "status"},
		),
		natsMessages: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "scheduler_nats_messages_total",
				Help: "Total number of NATS messages",
			},
			[]string{"type", "status"},
		),
		etcdOperations: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "scheduler_etcd_operations_total",
				Help: "Total number of etcd operations",
			},
			[]string{"operation", "status"},
		),
	}

	prometheus.MustRegister(
		m.tasksTotal,
		m.tasksActive,
		m.taskExecutionTime,
		m.taskRetries,
		m.dlqEntries,
		m.leaderElections,
		m.workerConnections,
		m.kafkaMessages,
		m.natsMessages,
		m.etcdOperations,
	)

	return m
}

func (m *PrometheusMetrics) IncTaskTotal(status models.TaskStatus) {
	m.tasksTotal.WithLabelValues(string(status)).Inc()
}

func (m *PrometheusMetrics) SetTasksActive(count int) {
	m.tasksActive.Set(float64(count))
}

func (m *PrometheusMetrics) ObserveTaskExecution(taskID string, status models.TaskStatus, duration time.Duration) {
	m.taskExecutionTime.WithLabelValues(taskID, string(status)).Observe(duration.Seconds())
}

func (m *PrometheusMetrics) IncTaskRetries(taskID string) {
	m.taskRetries.WithLabelValues(taskID).Inc()
}

func (m *PrometheusMetrics) SetDLQEntries(count int) {
	m.dlqEntries.Set(float64(count))
}

func (m *PrometheusMetrics) IncLeaderElections() {
	m.leaderElections.Inc()
}

func (m *PrometheusMetrics) SetWorkerConnections(count int) {
	m.workerConnections.Set(float64(count))
}

func (m *PrometheusMetrics) IncKafkaMessage(msgType, status string) {
	m.kafkaMessages.WithLabelValues(msgType, status).Inc()
}

func (m *PrometheusMetrics) IncNATSMessage(msgType, status string) {
	m.natsMessages.WithLabelValues(msgType, status).Inc()
}

func (m *PrometheusMetrics) IncETCDOperation(operation, status string) {
	m.etcdOperations.WithLabelValues(operation, status).Inc()
}

func (m *PrometheusMetrics) Handler() http.Handler {
	return promhttp.Handler()
}

func (m *PrometheusMetrics) UpdateFromTask(task *models.Task) {
	m.IncTaskTotal(task.Status)
}

func (m *PrometheusMetrics) UpdateActiveTasksCount(count int) {
	m.SetTasksActive(count)
}

func (m *PrometheusMetrics) UpdateFromJob(job *models.Job) {
	if job.StartedAt != nil && job.CompletedAt != nil {
		duration := job.CompletedAt.Sub(*job.StartedAt)
		m.ObserveTaskExecution(job.TaskID, job.Status, duration)
	}
}