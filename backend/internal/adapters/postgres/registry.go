package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/lib/pq"
	"github.com/vibe-k8s-paas/backend/internal/domain"
)

var (
	ErrNotFound = errors.New("not found")
	ErrConflict = errors.New("conflict")
)

type Registry struct{ db *sql.DB }

type Cluster struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

func OpenRegistry(ctx context.Context, dsn string) (*Registry, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	if err = db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	_, err = db.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS vibe_users (
 id text PRIMARY KEY, name text NOT NULL UNIQUE, token_hash bytea NOT NULL UNIQUE
);
CREATE TABLE IF NOT EXISTS vibe_clusters (
 id text PRIMARY KEY, name text NOT NULL UNIQUE, kubeconfig bytea NOT NULL
);
CREATE TABLE IF NOT EXISTS vibe_cluster_permissions (
 user_id text NOT NULL REFERENCES vibe_users(id) ON DELETE CASCADE,
 cluster_id text NOT NULL REFERENCES vibe_clusters(id) ON DELETE CASCADE,
 role text NOT NULL CHECK (role IN ('read', 'write', 'admin')),
 PRIMARY KEY (user_id, cluster_id)
);
CREATE TABLE IF NOT EXISTS vibe_audit (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 actor text NOT NULL, action text NOT NULL, cluster_id text NOT NULL,
 correlation_id text NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS vibe_jobs (
 id text PRIMARY KEY,
 cluster_id text NOT NULL REFERENCES vibe_clusters(id) ON DELETE CASCADE,
 type text NOT NULL,
 status text NOT NULL CHECK (status IN ('queued', 'running', 'succeeded', 'failed')),
 actor text NOT NULL,
 correlation_id text NOT NULL,
 payload jsonb NOT NULL,
 result jsonb,
 error text,
 created_at timestamptz NOT NULL DEFAULT now(),
 started_at timestamptz,
 finished_at timestamptz
);
CREATE INDEX IF NOT EXISTS vibe_jobs_cluster_created_idx ON vibe_jobs (cluster_id, created_at DESC);`)
	if err != nil {
		db.Close()
		return nil, err
	}
	return &Registry{db: db}, nil
}

func (s *Registry) Close() error { return s.db.Close() }

func (s *Registry) UserByToken(ctx context.Context, hash []byte) (string, error) {
	var id string
	err := s.db.QueryRowContext(ctx, `SELECT id FROM vibe_users WHERE token_hash=$1`, hash).Scan(&id)
	return id, translate(err)
}

func (s *Registry) CreateUser(ctx context.Context, id, name string, hash []byte, actor, correlation string) error {
	return s.mutate(ctx, actor, "user.create:"+id, "", correlation, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO vibe_users (id,name,token_hash) VALUES ($1,$2,$3)`, id, name, hash)
		return err
	})
}

func (s *Registry) DeleteUser(ctx context.Context, id, actor, correlation string) error {
	return s.mutate(ctx, actor, "user.delete:"+id, "", correlation, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `DELETE FROM vibe_users WHERE id=$1`, id)
		return affected(result, err)
	})
}

func (s *Registry) CreateCluster(ctx context.Context, id, name string, encrypted []byte, actor, correlation string) error {
	return s.mutate(ctx, actor, "cluster.register", id, correlation, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO vibe_clusters (id,name,kubeconfig) VALUES ($1,$2,$3)`, id, name, encrypted)
		return err
	})
}

func (s *Registry) UpdateKubeconfig(ctx context.Context, id string, encrypted []byte, actor, correlation string) error {
	return s.mutate(ctx, actor, "cluster.kubeconfig.update", id, correlation, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `UPDATE vibe_clusters SET kubeconfig=$2 WHERE id=$1`, id, encrypted)
		return affected(result, err)
	})
}

func (s *Registry) DeleteCluster(ctx context.Context, id, actor, correlation string) error {
	return s.mutate(ctx, actor, "cluster.unregister", id, correlation, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `DELETE FROM vibe_clusters WHERE id=$1`, id)
		return affected(result, err)
	})
}

func (s *Registry) Clusters(ctx context.Context, userID string, global bool) ([]Cluster, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT c.id,c.name FROM vibe_clusters c
WHERE $1 OR EXISTS (SELECT 1 FROM vibe_cluster_permissions p WHERE p.cluster_id=c.id AND p.user_id=$2)
ORDER BY c.name, c.id`, global, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	clusters := []Cluster{}
	for rows.Next() {
		var c Cluster
		if err := rows.Scan(&c.ID, &c.Name); err != nil {
			return nil, err
		}
		clusters = append(clusters, c)
	}
	return clusters, rows.Err()
}

func (s *Registry) Kubeconfig(ctx context.Context, clusterID string) ([]byte, error) {
	var value []byte
	err := s.db.QueryRowContext(ctx, `SELECT kubeconfig FROM vibe_clusters WHERE id=$1`, clusterID).Scan(&value)
	return value, translate(err)
}

func (s *Registry) Role(ctx context.Context, userID, clusterID string) (string, error) {
	var role string
	err := s.db.QueryRowContext(ctx, `SELECT role FROM vibe_cluster_permissions WHERE user_id=$1 AND cluster_id=$2`, userID, clusterID).Scan(&role)
	return role, translate(err)
}

func (s *Registry) Grant(ctx context.Context, clusterID, userID, role, actor, correlation string) error {
	return s.mutate(ctx, actor, "permission.set:"+userID+":"+role, clusterID, correlation, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `INSERT INTO vibe_cluster_permissions (cluster_id,user_id,role)
SELECT c.id,u.id,$3 FROM vibe_clusters c CROSS JOIN vibe_users u WHERE c.id=$1 AND u.id=$2
ON CONFLICT (user_id,cluster_id) DO UPDATE SET role=EXCLUDED.role`, clusterID, userID, role)
		return affected(result, err)
	})
}

func (s *Registry) Revoke(ctx context.Context, clusterID, userID, actor, correlation string) error {
	return s.mutate(ctx, actor, "permission.revoke:"+userID, clusterID, correlation, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `DELETE FROM vibe_cluster_permissions WHERE cluster_id=$1 AND user_id=$2`, clusterID, userID)
		return affected(result, err)
	})
}

// CreateJob stores a queued job and its audit record in one transaction. The
// audit row is written before the API publishes the job to the queue.
func (s *Registry) CreateJob(ctx context.Context, job domain.Job) error {
	return s.mutate(ctx, job.Actor, "job.create:"+job.Type+":"+job.ID, job.ClusterID, job.CorrelationID, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO vibe_jobs (id,cluster_id,type,status,actor,correlation_id,payload)
VALUES ($1,$2,$3,$4,$5,$6,$7)`, job.ID, job.ClusterID, job.Type, job.Status, job.Actor, job.CorrelationID, string(job.Payload))
		return err
	})
}

// Job returns a persisted job.
func (s *Registry) Job(ctx context.Context, id string) (domain.Job, error) {
	var job domain.Job
	var payload, result []byte
	var started, finished sql.NullTime
	var message sql.NullString
	err := s.db.QueryRowContext(ctx, `SELECT id,cluster_id,type,status,payload,result,error,created_at,started_at,finished_at
FROM vibe_jobs WHERE id=$1`, id).
		Scan(&job.ID, &job.ClusterID, &job.Type, &job.Status, &payload, &result, &message, &job.CreatedAt, &started, &finished)
	if err != nil {
		return domain.Job{}, translate(err)
	}
	job.Payload = payload
	if result != nil {
		job.Result = result
	}
	job.Error = message.String
	if started.Valid {
		job.StartedAt = &started.Time
	}
	if finished.Valid {
		job.FinishedAt = &finished.Time
	}
	return job, nil
}

// StartJob atomically claims a queued job. It returns false when another worker
// already claimed the job or when it reached a terminal state.
func (s *Registry) StartJob(ctx context.Context, id string) (bool, error) {
	result, err := s.db.ExecContext(ctx, `UPDATE vibe_jobs SET status=$2, started_at=now() WHERE id=$1 AND status=$3`, id, domain.JobRunning, domain.JobQueued)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	if affected == 1 {
		return true, nil
	}
	var status string
	err = s.db.QueryRowContext(ctx, `SELECT status FROM vibe_jobs WHERE id=$1`, id).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return false, ErrNotFound
	}
	if err != nil {
		return false, err
	}
	return false, nil
}

// FinishJob records the terminal state and an audit entry. Finishing an
// already-finished job is a no-op so that redelivered messages stay harmless.
func (s *Registry) FinishJob(ctx context.Context, id, status string, result json.RawMessage, message string) error {
	if status != domain.JobSucceeded && status != domain.JobFailed {
		return fmt.Errorf("invalid final job status %q", status)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var clusterID, jobType, actor, correlation, current string
	err = tx.QueryRowContext(ctx, `SELECT cluster_id,type,actor,correlation_id,status FROM vibe_jobs WHERE id=$1 FOR UPDATE`, id).
		Scan(&clusterID, &jobType, &actor, &correlation, &current)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if current == domain.JobSucceeded || current == domain.JobFailed {
		return nil
	}
	var resultValue, messageValue any
	if len(result) > 0 {
		resultValue = string(result)
	}
	if message != "" {
		messageValue = message
	}
	if _, err = tx.ExecContext(ctx, `UPDATE vibe_jobs SET status=$2, result=$3, error=$4, started_at=COALESCE(started_at, now()), finished_at=now() WHERE id=$1`,
		id, status, resultValue, messageValue); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO vibe_audit (actor,action,cluster_id,correlation_id) VALUES ($1,$2,$3,$4)`,
		actor, "job."+status+":"+jobType, clusterID, correlation); err != nil {
		return fmt.Errorf("audit: %w", err)
	}
	return tx.Commit()
}

func (s *Registry) mutate(ctx context.Context, actor, action, clusterID, correlation string, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return translate(err)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO vibe_audit (actor,action,cluster_id,correlation_id) VALUES ($1,$2,$3,$4)`,
		actor, action, clusterID, correlation)
	if err != nil {
		return fmt.Errorf("audit: %w", err)
	}
	return tx.Commit()
}

func affected(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count == 0 {
		return ErrNotFound
	}
	return nil
}

func translate(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	var pqErr *pq.Error
	if errors.As(err, &pqErr) {
		switch pqErr.Code {
		case "23505": // unique_violation
			return ErrConflict
		case "23503": // foreign_key_violation, such as an unknown cluster
			return ErrNotFound
		}
	}
	return err
}
