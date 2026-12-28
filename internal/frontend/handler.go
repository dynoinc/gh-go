package frontend

import (
	"context"
	"database/sql"
	"errors"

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
		return nil, status.Error(codes.Internal, err.Error())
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
			return nil, status.Error(codes.NotFound, err.Error())
		}
		return nil, status.Error(codes.Internal, err.Error())
	}

	return frontendpb.GetResponse_builder{Value: value}.Build(), nil
}
