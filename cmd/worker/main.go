package main

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/viper"

	"distributed-scheduler/internal/config"
	"distributed-scheduler/internal/logging"
	"distributed-scheduler/internal/worker"
)

func main() {
	cfg := loadConfig()
	
	logger := logging.NewLogger(&cfg.Logging, "worker")
	logger.Info("Starting distributed scheduler worker")

	workerID := getWorkerID()
	logger.WithFields(logging.Fields{"worker_id": workerID}).Info("Worker initialized")

	executor, err := worker.NewExecutor(cfg, workerID, 3)
	if err != nil {
		logger.WithError(err).Fatal("Failed to create executor")
	}

	if err := executor.Start(); err != nil {
		logger.WithError(err).Fatal("Failed to start executor")
	}

	waitForShutdown(logger)

	logger.Info("Shutting down worker")
	executor.Stop()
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

func getWorkerID() string {
	workerID := os.Getenv("WORKER_ID")
	if workerID == "" {
		hostname, _ := os.Hostname()
		workerID = fmt.Sprintf("worker-%s", hostname)
	}
	return workerID
}

func waitForShutdown(logger *logging.Logger) {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	
	sig := <-sigChan
	logger.WithFields(logging.Fields{"signal": sig.String()}).Info("Received shutdown signal")
}