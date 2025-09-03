package httpx

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
)

type IdempoRepo struct {
	db *pgxpool.Pool
}

func NewIdempoRepo(db *pgxpool.Pool) *IdempoRepo {
	return &IdempoRepo{db: db}
}

func (r *IdempoRepo) Get(ctx context.Context, key string) (int, []byte, bool, error) {
	var code int
	var body []byte
	err := r.db.QueryRow(ctx,
		`SELECT response_code, response_body
		 FROM idempotency_keys WHERE key=$1`, key).
		Scan(&code, &body)
	if err != nil {
		return 0, nil, false, nil // not found is ok
	}
	return code, body, true, nil
}

func (r *IdempoRepo) Save(ctx context.Context, key, reqHash string, code int, body []byte) error {
	_, err := r.db.Exec(ctx,
		`INSERT INTO idempotency_keys (key, request_hash, response_code, response_body)
		 VALUES ($1,$2,$3,$4)
		 ON CONFLICT (key) DO UPDATE
		 SET response_code=EXCLUDED.response_code,
		     response_body=EXCLUDED.response_body,
		     updated_at=now()`,
		key, reqHash, code, body)
	return err
}

// Helper to compute a deterministic request hash
func ComputeHash(r *http.Request, body []byte) string {
	h := sha256.New()
	h.Write([]byte(r.Method))
	h.Write([]byte("|"))
	h.Write([]byte(r.URL.Path))
	h.Write([]byte("|"))
	h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}

// Encode JSON response
func JSONResponse(w http.ResponseWriter, code int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
