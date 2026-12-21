package env

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestInputPolicyCanPrompt(t *testing.T) {
	cases := []struct {
		name       string
		vars       map[string]string
		stdin, err bool
		runner     bool
		ok         bool
		reason     string
		agent      string
	}{
		{name: "all ok", stdin: true, err: true, ok: true},
		{name: "no input", vars: map[string]string{"SLING_NO_INPUT": "true"}, stdin: true, err: true, reason: "no_input"},
		{name: "runner", stdin: true, err: true, runner: true, reason: "runner"},
		{name: "ci", vars: map[string]string{"CI": "true"}, stdin: true, err: true, reason: "ci"},
		{name: "ci false", vars: map[string]string{"CI": "false"}, stdin: true, err: true, ok: true},
		{name: "agent", vars: map[string]string{"CLAUDECODE": "1"}, stdin: true, err: true, reason: "agent", agent: "CLAUDECODE"},
		{name: "agent empty", vars: map[string]string{"CLAUDECODE": ""}, stdin: true, err: true, ok: true},
		{name: "second agent", vars: map[string]string{"OPENCODE": "1"}, stdin: true, err: true, reason: "agent", agent: "OPENCODE"},
		{name: "no stdin tty", stdin: false, err: true, reason: "no_tty"},
		{name: "no stderr tty", stdin: true, err: false, reason: "no_tty"},
		{name: "no input wins", vars: map[string]string{"SLING_NO_INPUT": "1", "CI": "1"}, runner: true, reason: "no_input"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := InputPolicy{stdinTTY: c.stdin, stderrTTY: c.err, runner: c.runner, getenv: func(k string) string { return c.vars[k] }}
			ok, reason := p.CanPrompt()
			assert.Equal(t, c.ok, ok)
			assert.Equal(t, c.reason, reason)
			assert.Equal(t, c.agent, p.Agent())
		})
	}
}
