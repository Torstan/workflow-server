package store

import (
	"fmt"
	"testing"
)

func FuzzValidateAcyclic(f *testing.F) {
	f.Add(uint8(4), []byte{0x01, 0x02, 0x04})
	f.Add(uint8(3), []byte{0x02, 0x04, 0x01})
	f.Add(uint8(6), []byte{0x15, 0x2a, 0x03, 0x10, 0x08, 0x01})

	f.Fuzz(func(t *testing.T, rawN uint8, edgeBits []byte) {
		n := int(rawN%16) + 1
		tasks := make([]NewTask, n)
		adj := make([][]int, n)
		bit := 0
		for i := range n {
			var deps []string
			for j := range n {
				if i == j {
					continue // self-dependencies are rejected before validateAcyclic
				}
				if bit/8 < len(edgeBits) && (edgeBits[bit/8]&(1<<uint(bit%8))) != 0 {
					deps = append(deps, fmt.Sprintf("k%d", j))
					adj[i] = append(adj[i], j)
				}
				bit++
			}
			tasks[i] = NewTask{Key: fmt.Sprintf("k%d", i), DependsOn: deps}
		}

		gotCycle := validateAcyclic(tasks) != nil
		wantCycle := dfsHasCycle(adj)
		if gotCycle != wantCycle {
			t.Fatalf("validateAcyclic cycle=%t, dfs oracle=%t (n=%d, adj=%v)", gotCycle, wantCycle, n, adj)
		}
	})
}

func dfsHasCycle(adj [][]int) bool {
	color := make([]uint8, len(adj)) // 0=unvisited, 1=visiting, 2=done
	var visit func(int) bool
	visit = func(u int) bool {
		color[u] = 1
		for _, v := range adj[u] {
			if color[v] == 1 || (color[v] == 0 && visit(v)) {
				return true
			}
		}
		color[u] = 2
		return false
	}
	for i := range adj {
		if color[i] == 0 && visit(i) {
			return true
		}
	}
	return false
}
