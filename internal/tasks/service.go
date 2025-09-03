package tasks

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Task model
type Task struct {
	ID          uuid.UUID `json:"id"`
	Title       string    `json:"title"`
	Description string    `json:"description"`
	Status      string    `json:"status"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// Service wraps DB access
type Service struct {
	db *pgxpool.Pool
}

func NewService(db *pgxpool.Pool) *Service {
	return &Service{db: db}
}

// Create inserts a task and appends an outbox event in the same transaction
func (s *Service) Create(ctx context.Context, title, description string) (Task, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return Task{}, err
	}
	defer tx.Rollback(ctx)

	var t Task
	err = tx.QueryRow(ctx,
		`INSERT INTO tasks (title, description, status)
		 VALUES ($1, $2, 'processing')
		 RETURNING id, title, description, status, created_at, updated_at`,
		title, description).
		Scan(&t.ID, &t.Title, &t.Description, &t.Status, &t.CreatedAt, &t.UpdatedAt)
	if err != nil {
		return Task{}, err
	}

	// Insert outbox event
	payload, _ := json.Marshal(t)
	_, err = tx.Exec(ctx,
		`INSERT INTO outbox (aggregate_type, aggregate_id, type, payload)
		 VALUES ($1, $2, $3, $4)`,
		"task", t.ID, "TaskCreated", payload)
	if err != nil {
		return Task{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return Task{}, err
	}
	return t, nil
}

// Get retrieves a task by ID
func (s *Service) Get(ctx context.Context, id uuid.UUID) (Task, error) {
	var t Task
	err := s.db.QueryRow(ctx,
		`SELECT id, title, description, status, created_at, updated_at
		 FROM tasks WHERE id=$1`, id).
		Scan(&t.ID, &t.Title, &t.Description, &t.Status, &t.CreatedAt, &t.UpdatedAt)
	if err != nil {
		return Task{}, err
	}
	return t, nil
}

var ErrNotFound = errors.New("task not found")
