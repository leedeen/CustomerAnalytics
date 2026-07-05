package ingest

import (
	"context"
	"fmt"

	"github.com/leedeen01/CustomerAnalytics/internal/model"
)

type EventPublisher interface {
	Publish(ctx context.Context, e model.ClickEvent) error
}

type StubPublisher struct { /* maybe a *slog.Logger later */
}

func (p StubPublisher) Publish(ctx context.Context, e model.ClickEvent) error {
	fmt.Printf("StubPublisher: publishing event: %+v\n", e)
	return nil
}
