package mr

import "fmt"
import "log"
import "net/rpc"
import "hash/fnv"
import "os"
import "io/ioutil"
import "encoding/json"


// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator


// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	coordSockName = sockname

	// Your worker implementation here.

	// uncomment to send the Example RPC to the coordinator.
	// CallExample()
	args := Task{Filename: ""}
	reply := Task{}

	for {
		call("Coordinator.GetMapTask", &args, &reply)
		if reply.Id == -1 {
			fmt.Println("No map tasks available. Exiting worker.")
			break
		}

		fmt.Println("Received filename: ", reply.Filename)

		err := callMapTask(mapf, reply)
		if err != nil {
			log.Fatalf("Error occurred while calling map task: %v", err)
		}

		var statusReply bool
		call("Coordinator.CompleteMapTask", &reply.Id, &statusReply)

		if statusReply {
			fmt.Println("Map task completed successfully for file: ", reply.Filename)
		} else {
			fmt.Println("Failed to complete map task for file: ", reply.Filename)
		}
	}
}

func callMapTask(mapf func(string, string) []KeyValue, task Task) error {
	file, err := os.Open(task.Filename)
	if err != nil {
		log.Fatalf("cannot open %v", task.Filename)
		return err
	}
	defer file.Close()
	content, err := ioutil.ReadAll(file)
	if err != nil {
		log.Fatalf("cannot read %v", task.Filename)
		return err
	}

	kva := mapf(task.Filename, string(content))
	// fmt.Println("Map function output: ")

	buckets := make([][]KeyValue, NReduce)
	for _, kv := range kva {
		bucket := ihash(kv.Key) % NReduce
		buckets[bucket] = append(buckets[bucket], kv)
	}

	for i := 0; i < NReduce; i++ {
		intFileName := fmt.Sprintf("mr-%d-%d", task.Id, i)
		intFile, err := os.OpenFile(intFileName, os.O_CREATE|os.O_WRONLY, 0666)
		if err != nil {
			log.Fatalf("cannot open intermediate file %v", intFileName)
			return err
		}

		enc := json.NewEncoder(intFile)
		for _, kv := range kva {
			enc.Encode(&kv)
		}

		intFile.Close()
	}

	return nil
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err != nil {
		log.Printf("%d: call failed err %v", os.Getpid(), err)
		return false
	}
	
	return true
}
