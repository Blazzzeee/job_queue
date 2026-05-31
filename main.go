package main

import (
	"context"
	"fmt"
	"job/job"
	"log"
	"os"
	"runtime/pprof"
	"time"
)

const FILE_NAME = "hello.txt"
const DEBUG = false

func main() {

	f, err := os.Create("cpu.prof")
	if err != nil {
		panic(err)
	}
	if err := pprof.StartCPUProfile(f); err != nil {
		panic(err)
	}
	defer pprof.StopCPUProfile()

	ctx := context.Background()
	runner := job.NewRunner()

	const TOTAL_JOBS = 10000

	runner.Submit(ctx, []string{
		"touch", FILE_NAME,
	}, job.Options{})

	ev := <-runner.Events

	if ev.Type == job.EventResult {
		job, err := runner.Store.Get(ev.Result.JobID)
		log.Println("job finished at : ", time.Now(), job, err)
	}

	for i := range TOTAL_JOBS {
		log.Println("Job enqueued at: ", time.Now())
		runner.Submit(ctx, []string{
			"sh",
			"-c",
			fmt.Sprintf("echo %d >> hello.txt", i),
		}, job.Options{})
		ev := <-runner.Events

		if ev.Type == job.EventResult {
			job, err := runner.Store.Get(ev.Result.JobID)
			log.Println("job finished at : ", time.Now(), job, err)
		}
	}

	if DEBUG {
		fmt.Println("Assessing job run for race conditions: ")
		FindRace(FILE_NAME)
	}

}
