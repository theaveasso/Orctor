package workerclient

import (
	"context"
	"net/http"

	"github.com/google/uuid"
	"github.com/theaveasso/orctor/internal/httpjson"
	"github.com/theaveasso/orctor/internal/stats"
	"github.com/theaveasso/orctor/internal/task"
)

type Client struct {
	base string
	http *http.Client
}

func New(addr string, hc *http.Client) *Client {
	return &Client{base: "http://" + addr, http: hc}
}

func (c *Client) StartTask(ctx context.Context, te task.TaskEvent) error {
	return httpjson.Do(ctx, c.http, http.MethodPost, c.base+"/tasks", te, nil, http.StatusCreated)
}

func (c *Client) StopTask(ctx context.Context, id uuid.UUID) error {
	return httpjson.Do(ctx, c.http, http.MethodDelete, c.base+"/tasks/"+id.String(), nil, nil, http.StatusNoContent)
}

func (c *Client) GetTasks(ctx context.Context) ([]task.Task, error) {
	var out []task.Task
	return out, httpjson.Do(ctx, c.http, http.MethodGet, c.base+"/tasks", nil, &out, http.StatusOK)
}

func (c *Client) GetStats(ctx context.Context) (stats.Stats, error) {
	var out stats.Stats
	return out, httpjson.Do(ctx, c.http, http.MethodGet, c.base+"/stats", nil, &out, http.StatusOK)
}
