package mr

import "fmt"
import "log"
import "net"
import "os"
import "net/rpc"
import "net/http"
import "sync"
import "time"

type TaskStatus int

const (
	Idle TaskStatus = iota
	InProgress
	Completed
)

type TaskTrack struct {
	Task Task
	Status TaskStatus
	LeaseExpiration time.Time
}

type Coordinator struct {
	
	// Your definitions here.
	files []string
	mu sync.Mutex
	mapTasks []TaskTrack
	pendingMapTasks int
	reduceTasks []TaskTrack
	pendingReduceTasks int
	nReduce int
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
			NReduce: c.nReduce,
		}

		c.mu.Lock()
		c.mapTasks = append(c.mapTasks, 
			TaskTrack{
				Task: mapTask,
				Status: Idle,
			})
		c.mu.Unlock()
	}

	c.mu.Lock()
	c.pendingMapTasks = len(c.mapTasks)
	c.mu.Unlock()
}

func (c *Coordinator) getMapTaskLocked(args *Task, reply *Task) error {
	for i := range c.mapTasks {
		if c.mapTasks[i].Status == InProgress && time.Now().After(c.mapTasks[i].LeaseExpiration) {
			c.mapTasks[i].Status = Idle
		}

		if c.mapTasks[i].Status == Idle {
			c.mapTasks[i].Status = InProgress
			c.mapTasks[i].LeaseExpiration = time.Now().Add(10 * time.Second) // Set lease expiration to 10 seconds from now

			reply.Id = c.mapTasks[i].Task.Id
			reply.Type = c.mapTasks[i].Task.Type
			reply.Filename = c.mapTasks[i].Task.Filename
			reply.NReduce = c.mapTasks[i].Task.NReduce

			// fmt.Printf("Assigned map task with ID %d to worker\n", reply.Id)
			return nil
		}
	}

	reply.Id = -1
	reply.Type = Wait
	reply.Filename = ""

	// fmt.Println("No idle map tasks available, worker will wait")
	return nil
}

func (c *Coordinator) CompleteMapTask(args *int, reply *bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	
	if *args < 0 || *args >= len(c.mapTasks) {
		*reply = false
		return fmt.Errorf("Invalid map task ID: %d", *args)
	}

	c.mapTasks[*args].Status = Completed
	c.pendingMapTasks--

	// fmt.Printf("Map task with ID %d marked as completed\n", *args)

	*reply = true

	if c.pendingMapTasks == 0 {
		// fmt.Println("All map tasks completed. Coordinator can proceed to reduce phase.")
		c.createReduceTasksLocked()
	}

	return nil
}

func (c *Coordinator) createReduceTasksLocked() {
	for i := 0; i < c.nReduce; i++ {
		reduceTask := Task{
			Id: i,
			Type: Reduce,
			Filename: "", // Reduce tasks don't have a specific filename
			NMap: len(c.files), // Pass the number of map tasks to the reduce task
		}

		c.reduceTasks = append(c.reduceTasks,
			TaskTrack{
				Task: reduceTask,
				Status: Idle,
			})

		// fmt.Printf("Created reduce task with ID %d\n", i)
	}

	c.pendingReduceTasks = len(c.reduceTasks)
}

func (c *Coordinator) getReduceTasksLocked(args *Task, reply *Task) error {
	for i := range c.reduceTasks {
		if c.reduceTasks[i].Status == InProgress && time.Now().After(c.reduceTasks[i].LeaseExpiration) {
			c.reduceTasks[i].Status = Idle
		}

		if c.reduceTasks[i].Status == Idle {
			c.reduceTasks[i].Status = InProgress
			c.reduceTasks[i].LeaseExpiration = time.Now().Add(10 * time.Second) // Set lease expiration to 10 seconds from now

			reply.Id = c.reduceTasks[i].Task.Id
			reply.Type = c.reduceTasks[i].Task.Type
			reply.Filename = c.reduceTasks[i].Task.Filename
			reply.NMap = c.reduceTasks[i].Task.NMap

			// fmt.Printf("Assigned reduce task with ID %d to worker\n", reply.Id)
			return nil
		}
	}

	reply.Id = -1
	reply.Type = Wait
	reply.Filename = ""

	// fmt.Println("No idle reduce tasks available, worker will wait")
	return nil
}

func (c *Coordinator) CompleteReduceTask(args *int, reply *bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	
	if *args < 0 || *args >= c.nReduce {
		*reply = false
		return fmt.Errorf("Invalid reduce task ID: %d", *args)
	}

	c.reduceTasks[*args].Status = Completed
	c.pendingReduceTasks--

	// fmt.Printf("Reduce task with ID %d marked as completed\n", *args)

	*reply = true

	// if c.pendingReduceTasks == 0 {
	// 	fmt.Println("All reduce tasks completed. Coordinator can proceed to reduce phase.")
	// }

	return nil
}

func (c *Coordinator) GetTask(args *Task, reply *Task) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.pendingMapTasks > 0 {
		return c.getMapTaskLocked(args, reply)
	} else if c.pendingReduceTasks > 0 {
		return c.getReduceTasksLocked(args, reply)
	}


	reply.Id = -1
	reply.Type = Exit
	reply.Filename = ""
	// fmt.Println("All tasks completed. Worker can exit.")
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
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.pendingMapTasks == 0 && c.pendingReduceTasks == 0 {
		ret = true
	}

	return ret
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	// Your code here.
	c.files = files
	c.nReduce = nReduce

	c.createMapTasks()


	c.server(sockname)
	return &c
}
