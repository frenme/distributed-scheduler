package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"
	"github.com/spf13/viper"

	"distributed-scheduler/internal/config"
	"distributed-scheduler/internal/logging"
	"distributed-scheduler/internal/scheduler"
	"distributed-scheduler/internal/consensus"
	"distributed-scheduler/internal/worker"
	"distributed-scheduler/pkg/api/rest"
	grpcapi "distributed-scheduler/pkg/api/grpc"
	"distributed-scheduler/pkg/metrics"
)

func main() {
	cfg := loadConfig()
	
	logger := logging.NewLogger(&cfg.Logging, "scheduler")
	logger.Info("Starting distributed scheduler")

	nodeID := getNodeID()
	logger.WithFields(logging.Fields{"node_id": nodeID}).Info("Node initialized")

	sched, err := scheduler.New(cfg, nodeID)
	if err != nil {
		logger.WithError(err).Fatal("Failed to create scheduler")
	}

	etcdClient, err := consensus.NewETCDClient(cfg.ETCD.Endpoints, cfg.ETCD.DialTimeout)
	if err != nil {
		logger.WithError(err).Fatal("Failed to create etcd client")
	}

	dlq := worker.NewDeadLetterQueue(cfg, etcdClient)

	prometheusMetrics := metrics.NewPrometheusMetrics()

	if err := sched.Start(); err != nil {
		logger.WithError(err).Fatal("Failed to start scheduler")
	}

	if err := dlq.Start(); err != nil {
		logger.WithError(err).Fatal("Failed to start DLQ")
	}

	restHandler := rest.NewHandler(sched, dlq)
	grpcServer := grpcapi.NewServer(sched, dlq)

	go startHTTPServer(cfg, restHandler, prometheusMetrics, logger)
	go startGRPCServer(cfg, grpcServer, logger)

	waitForShutdown(logger)

	logger.Info("Shutting down")
	sched.Stop()
	dlq.Stop()
	etcdClient.Close()
}

func loadConfig() *config.Config {
	viper.SetConfigName("config")
	viper.SetConfigType("yaml")
	viper.AddConfigPath(".")
	viper.AddConfigPath("/etc/scheduler/")
	viper.AddConfigPath("$HOME/.scheduler")

	viper.AutomaticEnv()

	cfg := config.DefaultConfig()

	if err := viper.ReadInConfig(); err != nil {
		fmt.Printf("Warning: Could not read config file: %v\n", err)
	}

	if err := viper.Unmarshal(cfg); err != nil {
		fmt.Printf("Warning: Could not unmarshal config: %v\n", err)
	}

	return cfg
}

func getNodeID() string {
	nodeID := os.Getenv("NODE_ID")
	if nodeID == "" {
		hostname, _ := os.Hostname()
		nodeID = fmt.Sprintf("scheduler-%s", hostname)
	}
	return nodeID
}

func startHTTPServer(cfg *config.Config, handler *rest.Handler, metrics *metrics.PrometheusMetrics, logger *logging.Logger) {
	mux := http.NewServeMux()
	
	mux.Handle("/", handler.Routes())
	mux.Handle("/metrics", metrics.Handler())

	addr := fmt.Sprintf("%s:%d", cfg.Server.Host, cfg.Server.HTTPPort)
	logger.WithFields(logging.Fields{"address": addr}).Info("Starting HTTP server")

	server := &http.Server{
		Addr:    addr,
		Handler: mux,
	}

	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.WithError(err).Fatal("HTTP server failed")
	}
}

func startGRPCServer(cfg *config.Config, server *grpcapi.Server, logger *logging.Logger) {
	addr := fmt.Sprintf("%s:%d", cfg.Server.Host, cfg.Server.GRPCPort)
	
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		logger.WithError(err).Fatal("Failed to listen on gRPC port")
	}

	s := grpc.NewServer()
	grpcapi.RegisterSchedulerServiceServer(s, server)

	logger.WithFields(logging.Fields{"address": addr}).Info("Starting gRPC server")

	if err := s.Serve(lis); err != nil {
		logger.WithError(err).Fatal("gRPC server failed")
	}
}

func waitForShutdown(logger *logging.Logger) {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	
	sig := <-sigChan
	logger.WithFields(logging.Fields{"signal": sig.String()}).Info("Received shutdown signal")
}