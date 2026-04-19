package job

import (
	"context"
	"fmt"
	"strconv"
	"time"
)

const queueSize = 1000

type EventType int

const (
	EventCancel EventType = iota
	EventResult
	EventTimeout
	EventShutdown
)

type Event struct {
	Type  EventType
	JobId ID
	// we add this just for type EventResult,
	// maybe we should use ctx here
	Result *WorkerResult
	// caller waits on this
	// TODO: Why do we need this ?
	Reply chan *any
}

// the consumer should start the event loop
type Runner struct {
	Store  *JobStore
	queue  *Queue
	worker *WorkerPool
	Result <-chan *WorkerResult
	events chan *Event
}

// TODO: use this interface for type safety
type Store interface {
	Get(id ID) (*Job, error)
	Push(job *Job) error
	Pop(id ID) (*Job, error)
	// TODO: Allow update to mutate Job
}

func NewRunner() *Runner {

	runner := &Runner{
		queue:  NewQueue(queueSize),
		worker: NewWorker(queueSize),
		Store:  NewStore(),
		// TODO: Deal with size in a better way
		events: make(chan *Event, queueSize),
	}

	runner.Result = runner.worker.Results
	// Link up the queue buffer to worker job buffer
	// (recieve only at worker end)
	runner.worker.jobs = runner.queue.buf
	runner.worker.Start()
	fmt.Println("Started worker pool...")

	return runner
}

func TransitionToFailed(runner *Runner, job *Job) error {
	store := runner.Store
	return store.Update(job.Id, func(j *Job) error {
		return j.Transition(StateFailed)
	})
}

func (runner *Runner) Submit(ctx context.Context, cmd []string, options Options) (ID, error) {
	job := MakeJob(cmd, options)
	store := runner.Store

	// add it in our persistence layer
	if err := store.Push(job); err != nil {
		_ = TransitionToFailed(runner, job)
		return "", err
	}

	// This will now get picked up by the worker
	if err := runner.queue.Enqueue(job); err != nil {
		_ = TransitionToFailed(runner, job)
		return "", err
	}

	// if job was enqueued mark it enqueue to the store
	store.Update(job.Id, func(j *Job) error {
		// init state machine
		// transition returns error
		return j.Transition(StateQueued)

	})

	return job.Id, nil
}

func (runner *Runner) Get(id ID) (*Job, error) {
	// maybe we should do more lol!
	return runner.Store.Get(id)

}

func MakeJob(cmd []string, options Options) *Job {

	job := &Job{
		Id:      JobId(),
		Cmd:     cmd,
		Options: options,
		State:   StateCreated,
		TimeStamps: JobTimeInfo{
			CreatedAt: time.Now(),
		},
	}

	return job
}

func (runner *Runner) Cancel(ctx context.Context, id ID) error {
	ev := &Event{Type: EventCancel, JobId: id}

	select {
	case runner.events <- ev:
		return nil

	default:
		return fmt.Errorf("Cancel failed")
	}
}

func (runner *Runner) List(ctx context.Context) []*Job {
	return runner.Store.GetAll()
}

func JobId() ID {
	return ID(strconv.FormatInt(time.Now().UnixNano(), 10))
}

func (r *Runner) loop(ctx context.Context) {
	timers := map[ID]*time.Timer{}

	for {
		select {
		case ev := <-r.events:

			switch ev.Type {

			case EventCancel:
				_, err := r.Store.Get(ev.JobId)

				if err == ErrJobNotFound {
					// inform job not found
				}

				// The transition will handle if we can mark it cancelled
				// the worker must check at time of execution if this can be done or not
				r.Store.Update(ev.JobId, func(j *Job) error {
					return j.Transition(StateCancelled)
				})

				// remove timeout since the job was cancelled
				// TODO: make this idiomatic later
				if t, ok := timers[ev.JobId]; ok {
					t.Stop()
					delete(timers, ev.JobId)
				}

				ev.Reply <- nil

			case EventTimeout:
				// the worker will pick it up from queue and exit instantly
				if job, err := r.Store.Get(ev.JobId); err == nil {
					r.Store.Update(job.Id, func(j *Job) error {
						return j.Transition(StateTimeout)
					})
				}

			case EventShutdown:
				// TODO: add gracefull shutdown later

			case EventResult:

				job, err := r.Store.Get(ev.JobId)

				if err != nil {
					// send reply to sender
				}

				if ev.Result.Err != nil && job.Attempts < job.Options.MaxRetries {
					r.Store.Update(job.Id, func(j *Job) error {
						j.Attempts++
						return nil
					})
					r.queue.Enqueue(job)
				} else if ev.Result.Err == nil {
					r.Store.Update(job.Id, func(j *Job) error {
						return j.Transition(StateSuccess)
					})
				} else {
					r.Store.Update(job.Id, func(j *Job) error {
						return j.Transition(StateFailed)
					})
				}
			}

		// this adds buffer , but it removes circular depdency from the worker
		// we are reinjecting the event here , instead we should allow the worker to inject the event here
		case res := <-r.worker.Results:
			r.events <- &Event{Type: EventResult, Result: res, JobId: res.JobID}
		}

	}
}
