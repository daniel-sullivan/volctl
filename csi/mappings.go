package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type mapping struct {
	pool, id, client string
	shared           bool
}

// Every watcher must be accounted for by the matching kernel client on a
// responding host. No inference from attachment records or management IPs.
type failoverReport struct {
	Images map[string][]uint64
	Local  map[string]uint64
}

func (a *agent) failoverStatus(ctx context.Context, pool string, audit bool) (string, error) {
	if audit {
		issues, err := a.auditMappings(pool)
		if err != nil {
			return "", err
		}
		if len(issues) > 0 {
			return "", fmt.Errorf("mapping audit: %s", strings.Join(issues, "; "))
		}
		return "clean", nil
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	out, err := a.hostCommand(ctx, pool, "watchers").Output()
	if err != nil {
		return "", fmt.Errorf("inspect RBD watchers: %w", err)
	}
	out, complete := bytes.CutSuffix(out, []byte("complete\n"))
	if !complete {
		return "", fmt.Errorf("incomplete RBD watcher scan")
	}
	r := failoverReport{Images: map[string][]uint64{}, Local: map[string]uint64{}}
	for line := range bytes.Lines(out) {
		var row struct {
			Image   string
			Clients []uint64
		}
		if json.Unmarshal(line, &row) != nil || !incusVolumeID.MatchString(row.Image) || row.Clients == nil || r.Images[row.Image] != nil {
			return "", fmt.Errorf("invalid watcher report")
		}
		r.Images[row.Image] = row.Clients
	}
	maps, err := a.mappings()
	if err != nil {
		return "", err
	}
	for _, m := range maps {
		if m.pool != pool {
			continue
		}
		id, err := strconv.ParseUint(strings.TrimPrefix(m.client, "client"), 10, 64)
		if err != nil || id == 0 || m.shared || r.Local[m.id] != 0 {
			return "", fmt.Errorf("ambiguous kernel client for %s", m.id)
		}
		r.Local[m.id] = id
	}
	data, err := json.Marshal(r)
	return string(data), err
}

func (a *agent) mappings() ([]mapping, error) {
	root := a.sysRBD
	if root == "" {
		root = "/sys/bus/rbd/devices"
	}
	dirs, err := os.ReadDir(root)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	counts := map[string]int{}
	var out []mapping
	for _, dir := range dirs {
		fields := map[string]string{}
		for _, key := range []string{"name", "pool", "pool_ns", "current_snap", "client_id"} {
			data, err := os.ReadFile(filepath.Join(root, dir.Name(), key))
			if err != nil {
				return nil, err
			}
			fields[key] = strings.TrimSpace(string(data))
		}
		client := fields["client_id"]
		counts[client]++
		if fields["pool_ns"] == "" && fields["current_snap"] == "-" && incusVolumeID.MatchString(fields["name"]) {
			out = append(out, mapping{pool: fields["pool"], id: fields["name"], client: client})
		}
	}
	for i := range out {
		out[i].shared = counts[out[i].client] > 1
	}
	return out, nil
}

func (a *agent) auditMappings(pool string) ([]string, error) {
	maps, err := a.mappings()
	if err != nil {
		return nil, err
	}
	var issues []string
	for _, m := range maps {
		if m.pool != pool {
			continue
		}
		var reasons []string
		data, err := os.ReadFile(filepath.Join(a.attachmentDir, a.owner, pool, m.id))
		fields := strings.Fields(string(data))
		switch {
		case os.IsNotExist(err):
			reasons = append(reasons, "unrecorded")
		case err != nil:
			return nil, err
		case len(fields) != 3:
			reasons = append(reasons, "invalid record")
		default:
			live, err := a.attachmentPresent(context.Background(), fields[2], fields[0], true)
			if err != nil {
				return nil, err
			}
			if !live {
				reasons = append(reasons, "obsolete UID")
			}
		}
		if m.shared {
			reasons = append(reasons, "shared client")
		}
		if len(reasons) > 0 {
			issues = append(issues, fmt.Sprintf("%s/%s %s: %s", m.pool, m.id, m.client, strings.Join(reasons, ", ")))
		}
	}
	return issues, nil
}
