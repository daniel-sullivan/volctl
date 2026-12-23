package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

type mapping struct {
	pool, id, client string
	shared           bool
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
			live, err := a.present(context.Background(), fields[2], fields[0])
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
