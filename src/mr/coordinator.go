package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
)

type Coordinator struct {
	mu     sync.Mutex
	status map[string]Status
}

type Status string

const (
	Pending    Status = "pending"
	Processing Status = "processing"
	Done       Status = "done"
)

func NewCoordinator(files []string) *Coordinator {
	from_files := make(map[string]Status)
	for _, f := range files {
		from_files[f] = Pending
	}

	return &Coordinator{
		status: from_files,
	}
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// func (c *Coordinator) SetStatus(file_name string, status Status) {
// 	c.mu.Lock()
// 	defer c.mu.Unlock()

// 	c.status[file_name] = status
// }

// func (c *Coordinator) GetStatus(file_name string) Status {
// 	c.mu.Lock()
// 	defer c.mu.Unlock()

// 	return c.status[file_name]
// }

func (c *Coordinator) TakeTask(args *ExampleArgs, reply *TaskRequestReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	for file_name, status := range c.status {
		if status != Done {
			log.Printf("Task taken: %s", file_name)
			c.status[file_name] = Processing
			reply.TaskFileName = file_name
			break
		}
	}

	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, status := range c.status {
		// log.Printf("File: %s, %s", file, status)
		if status != Done {
			return false
		}
	}

	log.Printf("All done!")

	return true
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := NewCoordinator(files)

	// Your code here.

	c.server()
	return c
}
