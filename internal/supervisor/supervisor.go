// Package supervisor keeps a set of worker processes alive, and can kill them.
package supervisor

import (
	"context"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/ayushkumar1161/payonce/internal/worker"
)

type Status struct {
	Slot     int       `json:"slot"`
	PID      int       `json:"pid"`
	Alive    bool      `json:"alive"`
	Since    time.Time `json:"since"`
	Restarts int       `json:"restarts"`
}

type Crash struct {
	At     time.Time `json:"at"`
	Slot   int       `json:"slot"`
	PID    int       `json:"pid"`
	Reason string    `json:"reason"`
}

type slot struct {
	Status
	cmd *exec.Cmd
}

type Supervisor struct {
	command []string
	env     []string

	mu      sync.Mutex
	slots   []*slot
	crashes []Crash // most recent last, capped
	total   int
	byCause map[string]int
	wg      sync.WaitGroup
}

// New prepares n workers. command is the program (and arguments) that runs one.
func New(n int, command, env []string) *Supervisor {
	s := &Supervisor{command: command, env: env, byCause: map[string]int{}}
	for i := range n {
		s.slots = append(s.slots, &slot{Status: Status{Slot: i + 1}})
	}
	return s
}

func (s *Supervisor) Start(ctx context.Context) {
	for _, sl := range s.slots {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			for ctx.Err() == nil {
				s.runOnce(ctx, sl)
				select {
				case <-ctx.Done():
				case <-time.After(150 * time.Millisecond): // avoid a hot restart loop
				}
			}
		}()
	}
}

// Wait returns once every worker has stopped after the context ended.
func (s *Supervisor) Wait() { s.wg.Wait() }

func (s *Supervisor) runOnce(ctx context.Context, sl *slot) {
	cmd := exec.Command(s.command[0], s.command[1:]...)
	cmd.Env = append(os.Environ(), s.env...)
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err == nil {
		err = cmd.Start()
	}
	if err != nil {
		s.record(sl, 0, "failed to start: "+err.Error())
		time.Sleep(time.Second)
		return
	}
	s.mu.Lock()
	sl.cmd, sl.PID, sl.Alive, sl.Since = cmd, cmd.Process.Pid, true, time.Now()
	s.mu.Unlock()

	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			stdin.Close() // asks the worker to finish what it is doing
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				_ = cmd.Process.Kill()
			}
		case <-done:
		}
	}()
	err = cmd.Wait()
	close(done)

	s.mu.Lock()
	sl.Alive = false
	s.mu.Unlock()
	if ctx.Err() == nil {
		s.record(sl, cmd.Process.Pid, reason(cmd.ProcessState, err))
	}
}

func reason(st *os.ProcessState, err error) string {
	if i := st.ExitCode() - 101; i >= 0 && i < len(worker.CrashPoints) {
		return worker.CrashPoints[i].Meaning
	}
	if st.ExitCode() == killedExitCode {
		return "killed from outside"
	}
	return fmt.Sprintf("exited unexpectedly (%v)", err)
}

// Process.Kill ends a Windows process with exit code 1; on Unix a process ended
// by a signal reports -1.
var killedExitCode = func() int {
	if os.PathSeparator == '\\' {
		return 1
	}
	return -1
}()

func (s *Supervisor) record(sl *slot, pid int, why string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sl.Restarts++
	s.total++
	s.byCause[why]++
	s.crashes = append(s.crashes, Crash{At: time.Now(), Slot: sl.Slot, PID: pid, Reason: why})
	if len(s.crashes) > 200 {
		s.crashes = s.crashes[len(s.crashes)-200:]
	}
}

// Kill terminates live workers immediately: one of them, or all. It returns
// how many it hit.
func (s *Supervisor) Kill(all bool) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Oldest first, so repeated presses do not keep hitting the same slot.
	var victims []*slot
	for _, sl := range s.slots {
		if !sl.Alive {
			continue
		}
		if all || len(victims) == 0 {
			victims = append(victims, sl)
		} else if sl.Since.Before(victims[0].Since) {
			victims[0] = sl
		}
	}
	for _, sl := range victims {
		_ = sl.cmd.Process.Kill()
	}
	return len(victims)
}

func (s *Supervisor) Snapshot() (workers []Status, recent []Crash, total int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sl := range s.slots {
		workers = append(workers, sl.Status)
	}
	return workers, append([]Crash{}, s.crashes...), s.total
}

// Totals counts every worker process lost so far, overall and by cause.
func (s *Supervisor) Totals() (int, map[string]int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.total, maps.Clone(s.byCause)
}
