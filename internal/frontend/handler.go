package frontend

import (
	"context"
	"database/sql"
	"errors"

	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/logging"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	frontendpb "github.com/dynoinc/gh-go/proto/frontend/v1"
)

// Backend provides the key-value operations used by the frontend.
type Backend interface {
	Put(ctx context.Context, key int64, value string) error
	Get(ctx context.Context, key int64) (string, error)
}

type handler struct {
	frontendpb.UnimplementedFrontendServiceServer

	backend Backend
}

func New(backend Backend) frontendpb.FrontendServiceServer {
	return &handler{backend: backend}
}

func (h *handler) Put(
	ctx context.Context,
	req *frontendpb.PutRequest,
) (*frontendpb.PutResponse, error) {
	if err := h.backend.Put(ctx, req.GetKey(), req.GetValue()); err != nil {
		return nil, backendError(ctx, err)
	}

	return &frontendpb.PutResponse{}, nil
}

func (h *handler) Get(
	ctx context.Context,
	req *frontendpb.GetRequest,
) (*frontendpb.GetResponse, error) {
	value, err := h.backend.Get(ctx, req.GetKey())
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, status.Error(codes.NotFound, "key not found")
		}

		return nil, backendError(ctx, err)
	}

	return frontendpb.GetResponse_builder{Value: value}.Build(), nil
}

func backendError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return status.FromContextError(context.Canceled).Err()
	case errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(context.DeadlineExceeded).Err()
	}

	logging.AddFields(ctx, logging.Fields{"backend.error", err.Error()})

	return status.Error(codes.Internal, "internal server error")
}
