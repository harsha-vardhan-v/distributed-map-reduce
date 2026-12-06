package mr

import "log"
import "net"
import "os"
import "net/rpc"
import "net/http"

type TaskStatus int

const (
	Idle TaskStatus = iota
	InProgress
	Completed
)

type MapTask struct {
	Task Task
	Status TaskStatus
}

type Coordinator struct {
	// Your definitions here.
	files []string
	mapTasks []MapTask

}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

func (c *Coordinator) createMapTasks() {
	for i, filename := range c.files {
		mapTask := Task{
			Id: i,
			Type: Map,
			Filename: filename,
		}

		c.mapTasks = append(c.mapTasks, 
			MapTask{
				Task: mapTask,
				Status: Idle,
			})
	}
}

func (c *Coordinator) GetMapTask(args *Task, reply *Task) error {
	taskId := 0

	for i, task := range c.mapTasks {
		if task.Status == Idle {
			taskId = i
			break
		}
	}

	reply.Id = c.mapTasks[taskId].Task.Id
	reply.Type = c.mapTasks[taskId].Task.Type
	reply.Filename = c.mapTasks[taskId].Task.Filename
	
	c.mapTasks[taskId].Status = InProgress

	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	ret := false

	// Your code here.


	return ret
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	// Your code here.
	c.files = files

	c.createMapTasks()


	c.server(sockname)
	return &c
}
