package main

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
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

// A sweep has no filter. A placement request additionally returns the number
// of live volumes on this host, without serializing unrelated records.
type volumeQuery struct{ id, claim string }

func (v *volctl) listContext(ctx context.Context, q volumeQuery) ([]vol, int, error) {
	args := []string{"list"}
	switch {
	case q.id != "":
		args = append(args, "--id", q.id)
	case q.claim != "":
		args = append(args, "--claim", q.claim)
	}
	out, err := v.ops.run(ctx, v.node, v.name, append(args, "--json")...)
	if err != nil {
		return nil, 0, err
	}
	var count int
	if q.claim != "" {
		var n string
		n, out, _ = strings.Cut(out, "\n")
		count, err = strconv.Atoi(n)
		if err != nil || count < 0 {
			return nil, 0, fmt.Errorf("invalid placement count from %s", v.name)
		}
	}
	var vs []vol
	if err := json.Unmarshal([]byte(out), &vs); err != nil {
		return nil, 0, fmt.Errorf("parse volctl list from %s: %w", v.name, err)
	}
	return vs, count, nil
}
