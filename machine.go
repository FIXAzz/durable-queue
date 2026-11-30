package queue

// Operation identifies a command in the replicated queue.
type Operation string

const (
	Submit  Operation = "submit"
	Claim   Operation = "claim"
	Ack     Operation = "ack"
	Advance Operation = "advance"
	Inspect Operation = "inspect"
)

type Code string

const (
	OK         Code = "ok"
	Empty      Code = "empty"
	Missing    Code = "missing"
	Conflict   Code = "conflict"
	Invalid    Code = "invalid"
	StaleLease Code = "stale_lease"
)

type Command struct {
	ID      string
	Op      Operation
	Job     string
	Worker  string
	TTL     uint64
	Fence   uint64
	Payload string
}

type Job struct {
	ID         string
	Payload    string
	Worker     string
	Fence      uint64
	LeaseUntil uint64
	Done       bool
	Result     string
}

type Result struct {
	Code  Code
	Clock uint64
	Job   Job
}

type receipt struct {
	Command Command
	Result  Result
}

type machine struct {
	Clock    uint64
	Jobs     map[string]Job
	Order    []string
	Receipts map[string]receipt
}

func newMachine() machine {
	return machine{Jobs: make(map[string]Job), Receipts: make(map[string]receipt)}
}

func (m *machine) apply(command Command) Result {
	if command.ID == "" || len(command.ID) > 128 {
		return Result{Code: Invalid, Clock: m.Clock}
	}
	if old, found := m.Receipts[command.ID]; found {
		if old.Command != command {
			return Result{Code: Conflict, Clock: m.Clock}
		}
		return old.Result
	}
	result := m.applyNew(command)
	m.Receipts[command.ID] = receipt{Command: command, Result: result}
	return result
}

func (m *machine) applyNew(c Command) Result {
	r := Result{Code: OK, Clock: m.Clock}
	job, found := m.Jobs[c.Job]
	if len(c.Job) > 128 || len(c.Worker) > 128 || len(c.Payload) > 4096 {
		r.Code = Invalid
		return r
	}

	switch c.Op {
	case Submit:
		switch {
		case c.Job == "":
			r.Code = Invalid
		case found:
			r.Code = Conflict
		default:
			r.Job = Job{ID: c.Job, Payload: c.Payload}
			m.Jobs[c.Job] = r.Job
			m.Order = append(m.Order, c.Job)
		}
	case Claim:
		if c.Worker == "" || c.TTL == 0 || c.TTL > 1000 || c.TTL > ^uint64(0)-m.Clock {
			r.Code = Invalid
			return r
		}
		for _, id := range m.Order {
			candidate := m.Jobs[id]
			if candidate.Done || candidate.LeaseUntil > m.Clock || candidate.Fence == ^uint64(0) {
				continue
			}
			candidate.Worker = c.Worker
			candidate.Fence++
			candidate.LeaseUntil = m.Clock + c.TTL
			m.Jobs[id] = candidate
			r.Job = candidate
			return r
		}
		r.Code = Empty
	case Ack:
		switch {
		case !found:
			r.Code = Missing
		case job.Done || job.Worker != c.Worker || job.Fence != c.Fence || job.LeaseUntil <= m.Clock:
			r.Code = StaleLease
		default:
			job.Done = true
			job.Result = c.Payload
			m.Jobs[job.ID] = job
			r.Job = job
		}
	case Advance:
		if m.Clock == ^uint64(0) {
			r.Code = Invalid
			break
		}
		m.Clock++
		r.Clock = m.Clock
	case Inspect:
		if found {
			r.Job = job
		} else {
			r.Code = Missing
		}
	default:
		r.Code = Invalid
	}
	return r
}
