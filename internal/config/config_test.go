package config

import "testing"

// --- Unit tests --- //

func TestCassandraNodes(t *testing.T) {
	nodes := make([]string, 3)
	errNodes := make([]string, 3)

	nodes[0] = "127.0.0.1:9042"
	nodes[1] = "150.254.32.69:9042"
	nodes[2] = "192.168.0.100:9042"

	errNodes[0] = "127.0.0.1:9042"
	errNodes[1] = "150.254.32.69:100"
	errNodes[2] = "192.168.0.100:-9042"

	goodCass := CassandraConfig{
		Nodes: nodes,
		Replication_factor: 3,
		Keyspace: "anti_interrupt",
	}

	badCass := CassandraConfig{
		Nodes: errNodes,
		Replication_factor: -2,
	}
	
	err := goodCass.Validate(); if err == nil {
		t.Log("Correct cassandra configuration passes validation")
	} else {
		t.Error("goodCass validation error", err)
		t.Fail()
	}

	err = badCass.Validate(); if err != nil {
		t.Log("Incorrect cassandra configuration flags error")	
	} else {
		t.Fail()
	}
}


func validRun() RunConfig {
	return RunConfig{Rooms: 2, UserPerRoom: 3, Freq: 100, TestMode: "random", Duration: 5,
		TelemetryCl: "ONE", DelayMs: 25, BatchFrames: 10, BatchMs: 25}
}

func TestRunConfigValidate(t *testing.T) {
	if err := validRun().Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	bad := []func(*RunConfig){
		func(c *RunConfig) { c.Rooms = 0 },
		func(c *RunConfig) { c.UserPerRoom = -1 },
		func(c *RunConfig) { c.Freq = 0 },
		func(c *RunConfig) { c.Freq = 5000 },
		func(c *RunConfig) { c.Duration = 0 },
		func(c *RunConfig) { c.TestMode = "nope" },
		func(c *RunConfig) { c.TestMode = "timeout" },
		func(c *RunConfig) { c.TelemetryCl = "ALL" },
		func(c *RunConfig) { c.TelemetryCl = "bogus" },
		func(c *RunConfig) { c.BatchFrames = 0 },
		func(c *RunConfig) { c.DelayMs = 0 },
	}
	for i, mut := range bad {
		c := validRun()
		mut(&c)
		if c.Validate() == nil {
			t.Errorf("case %d: invalid config accepted: %+v", i, c)
		}
	}
}

func TestOneShotAgentValidatesRunConfig(t *testing.T) {
	a := AgentConfig{OneShot: validRun()}
	if err := a.Validate(); err != nil {
		t.Fatalf("valid one-shot rejected: %v", err)
	}
	a.OneShot.Rooms = 0
	if a.Validate() == nil {
		t.Fatal("one-shot with zero rooms accepted")
	}
}
