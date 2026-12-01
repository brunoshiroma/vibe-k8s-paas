package postgres

import "context"

type Store struct{}

func New(_ string) *Store { return &Store{} }

func (s *Store) Ping(_ context.Context) error { return nil }
