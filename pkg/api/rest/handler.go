package rest

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/gorilla/mux"
	"distributed-scheduler/internal/models"
	"distributed-scheduler/internal/scheduler"
	"distributed-scheduler/internal/worker"
)

type Handler struct {
	scheduler *scheduler.Scheduler
	dlq       *worker.DeadLetterQueue
}

func NewHandler(s *scheduler.Scheduler, dlq *worker.DeadLetterQueue) *Handler {
	return &Handler{
		scheduler: s,
		dlq:       dlq,
	}
}

func (h *Handler) Routes() *mux.Router {
	r := mux.NewRouter()
	
	api := r.PathPrefix("/api/v1").Subrouter()
	
	api.HandleFunc("/tasks", h.createTask).Methods("POST")
	api.HandleFunc("/tasks", h.listTasks).Methods("GET")
	api.HandleFunc("/tasks/{id}", h.getTask).Methods("GET")
	api.HandleFunc("/tasks/{id}", h.updateTask).Methods("PUT")
	api.HandleFunc("/tasks/{id}", h.deleteTask).Methods("DELETE")
	
	api.HandleFunc("/dlq", h.getDLQStats).Methods("GET")
	api.HandleFunc("/dlq/entries", h.getDLQEntries).Methods("GET")
	api.HandleFunc("/dlq/entries/{id}", h.removeDLQEntry).Methods("DELETE")
	
	api.HandleFunc("/health", h.health).Methods("GET")
	
	return r
}

func (h *Handler) createTask(w http.ResponseWriter, r *http.Request) {
	var task models.Task
	if err := json.NewDecoder(r.Body).Decode(&task); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	if task.ID == "" {
		task.ID = fmt.Sprintf("task-%d", time.Now().Unix())
	}

	if err := h.scheduler.AddTask(&task); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(task)
}

func (h *Handler) listTasks(w http.ResponseWriter, r *http.Request) {
	tasks := h.scheduler.ListTasks()
	
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"tasks": tasks,
		"count": len(tasks),
	})
}

func (h *Handler) getTask(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	taskID := vars["id"]

	task, err := h.scheduler.GetTask(taskID)
	if err != nil {
		http.Error(w, "Task not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(task)
}

func (h *Handler) updateTask(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	taskID := vars["id"]

	var updatedTask models.Task
	if err := json.NewDecoder(r.Body).Decode(&updatedTask); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	updatedTask.ID = taskID

	if err := h.scheduler.RemoveTask(taskID); err != nil {
		http.Error(w, "Task not found", http.StatusNotFound)
		return
	}

	if err := h.scheduler.AddTask(&updatedTask); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(updatedTask)
}

func (h *Handler) deleteTask(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	taskID := vars["id"]

	if err := h.scheduler.RemoveTask(taskID); err != nil {
		http.Error(w, "Task not found", http.StatusNotFound)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) getDLQStats(w http.ResponseWriter, r *http.Request) {
	stats, err := h.dlq.GetDLQStats()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stats)
}

func (h *Handler) getDLQEntries(w http.ResponseWriter, r *http.Request) {
	limitStr := r.URL.Query().Get("limit")
	limit := 50
	
	if limitStr != "" {
		if l, err := strconv.Atoi(limitStr); err == nil && l > 0 {
			limit = l
		}
	}

	entries, err := h.dlq.GetFailedTasks(limit)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"entries": entries,
		"count":   len(entries),
	})
}

func (h *Handler) removeDLQEntry(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	entryID := vars["id"]

	if err := h.dlq.RemoveFromDLQ(entryID); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) health(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":    "healthy",
		"timestamp": time.Now().Unix(),
	})
}