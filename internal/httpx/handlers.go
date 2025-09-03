package httpx

import (
	"encoding/json"
	"io"
	"net/http"

	"tinytasks/internal/tasks"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

type CreateTaskRequest struct {
	Title       string `json:"title" example:"Write blog post"`
	Description string `json:"description" example:"Outbox + Idempotency demo"`
}

type ErrorResp map[string]string

// CreateTaskHandler is a named handler so swag can pick annotations.
//
// @Summary      Create task
// @Description  Create a new task (idempotent)
// @Tags         tasks
// @Accept       json
// @Produce      json
// @Param        Idempotency-Key header string false "Idempotency Key"
// @Param        task body CreateTaskRequest true "Task data"
// @Success      201  {object}  tasks.Task
// @Failure      400  {object}  ErrorResp
// @Failure      500  {object}  ErrorResp
// @Router       /tasks [post]
func CreateTaskHandler(svc *tasks.Service, idRepo *IdempoRepo) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		defer r.Body.Close()

		idKey := r.Header.Get("Idempotency-Key")
		reqHash := ComputeHash(r, body)

		if idKey != "" {
			if code, resp, found, _ := idRepo.Get(r.Context(), idKey); found {
				// Try to "refresh" the cached response to reflect latest DB state.
				// This keeps idempotency semantics (same key -> same resource),
				// but updates the body if the status progressed.
				var cached tasks.Task
				if err := json.Unmarshal(resp, &cached); err == nil && cached.ID != uuid.Nil {
					if latest, err := svc.Get(r.Context(), cached.ID); err == nil {
						// if status (or other fields) progressed, refresh cache & response
						if latest.Status != cached.Status || latest.UpdatedAt.After(cached.UpdatedAt) {
							if newBody, err := json.Marshal(latest); err == nil {
								// update idempotency store with the fresher body
								_ = idRepo.Save(r.Context(), idKey, ComputeHash(r, resp), code, newBody)
								resp = newBody
								w.Header().Set("Idempotency-Recovered", "true")
							}
						}
					}
				}
				w.Header().Set("Idempotency-Replayed", "true")
				w.WriteHeader(code)
				w.Write(resp)
				return
			}
		}

		var input CreateTaskRequest
		if err := json.Unmarshal(body, &input); err != nil || input.Title == "" {
			JSONResponse(w, http.StatusBadRequest, ErrorResp{"error": "invalid body"})
			return
		}

		t, err := svc.Create(r.Context(), input.Title, input.Description)
		if err != nil {
			JSONResponse(w, http.StatusInternalServerError, ErrorResp{"error": err.Error()})
			return
		}

		resp, _ := json.Marshal(t)
		if idKey != "" {
			_ = idRepo.Save(r.Context(), idKey, reqHash, http.StatusCreated, resp)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		w.Write(resp)
	}
}

// GetTaskHandler is a named handler so swag can pick annotations.
//
// @Summary      Get task
// @Description  Get task by ID
// @Tags         tasks
// @Produce      json
// @Param        id   path string true "Task ID"
// @Success      200  {object}  tasks.Task
// @Failure      400  {object}  ErrorResp
// @Failure      404  {object}  ErrorResp
// @Router       /tasks/{id} [get]
func GetTaskHandler(svc *tasks.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, err := uuid.Parse(chi.URLParam(r, "id"))
		if err != nil {
			JSONResponse(w, http.StatusBadRequest, ErrorResp{"error": "invalid id"})
			return
		}
		t, err := svc.Get(r.Context(), id)
		if err != nil {
			JSONResponse(w, http.StatusNotFound, ErrorResp{"error": "not found"})
			return
		}
		JSONResponse(w, http.StatusOK, t)
	}
}
