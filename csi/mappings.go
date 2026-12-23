package main

import (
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

func (a *agent) auditMappings() ([]string, error) {
	maps, err := a.mappings()
	if err != nil {
		return nil, err
	}
	var issues []string
	for _, m := range maps {
		files, err := filepath.Glob(filepath.Join(a.attachmentDir, "*", m.pool, m.id))
		if err != nil {
			return nil, err
		}
		var reasons []string
		if len(files) != 1 {
			reasons = append(reasons, "unrecorded")
		} else {
			data, err := os.ReadFile(files[0])
			if err != nil {
				return nil, err
			}
			if len(strings.Fields(string(data))) != 2 {
				reasons = append(reasons, "invalid record")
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
