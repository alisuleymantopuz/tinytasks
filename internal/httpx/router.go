package httpx

import (
	"tinytasks/internal/tasks"

	"github.com/go-chi/chi/v5"
)

func RegisterRoutes(r chi.Router, svc *tasks.Service, idRepo *IdempoRepo) {
	r.Post("/tasks", CreateTaskHandler(svc, idRepo))
	r.Get("/tasks/{id}", GetTaskHandler(svc))
}
