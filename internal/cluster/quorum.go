package cluster

import "strings"

func QuorumSize(n int) int {
	if n == 0 {
		return 1
	}
	return n/2 + 1
}

func ParsePeers(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}
