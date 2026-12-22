package alert

import "context"

// Service reads alerts.
type Service struct {
	repo *Repository
}

// NewService returns a Service.
func NewService(repo *Repository) *Service {
	return &Service{repo: repo}
}

// List returns a user's alerts per q: all of them unless q.Limit says otherwise, so that a client
// never mistakes a cut-off list for the whole.
func (s *Service) List(ctx context.Context, q Query) ([]Alert, error) {
	return s.repo.Find(ctx, q)
}
