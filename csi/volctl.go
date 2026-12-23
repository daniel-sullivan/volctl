package main

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
)

// argOK mirrors the agent's argument charset check.
var argOK = regexp.MustCompile(`^[A-Za-z0-9._:@=/-]+$`)
var environmentOK = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)

func environmentArgs(args []string, environment string) []string {
	if environment == "" {
		return args
	}
	return append(args, "--environment", environment)
}

// volctl is one backend: a storage pool whose target's volctl-agent runs operations for
// it, serving volumes over NVMe/TCP at target.
type volctl struct {
	name   string // pool name, as StorageClasses select it (parameters.pool)
	node   string // Kubernetes node running the pool's volctl-agent
	target string // NVMe/TCP target address (also the agent's stream address)
	ops    *opClient
}

type vol struct {
	ID          string `json:"id"`
	Size        int64  `json:"size"`
	Class       string `json:"class"`
	State       string `json:"state"`
	Host        string `json:"host"`
	Lifecycle   string `json:"lifecycle"`
	Name        string `json:"name"`
	NQN         string `json:"nqn"`
	Environment string `json:"environment"`
	Backend     string `json:"backend"`
}

func (v *volctl) run(args ...string) (string, error) {
	return v.ops.run(context.Background(), v.node, v.name, args...)
}

func (v *volctl) list() ([]vol, error) {
	return v.listContext(context.Background())
}

func (v *volctl) listContext(ctx context.Context) ([]vol, error) {
	out, err := v.ops.run(ctx, v.node, v.name, "list", "--json")
	if err != nil {
		return nil, err
	}
	var vs []vol
	if err := json.Unmarshal([]byte(out), &vs); err != nil {
		return nil, fmt.Errorf("parse volctl list from %s: %w", v.name, err)
	}
	return vs, nil
}
