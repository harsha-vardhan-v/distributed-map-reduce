package mr

import "fmt"
import "log"
import "net/rpc"
import "hash/fnv"
import "os"
import "io/ioutil"
import "io"
import "encoding/json"
import "time"
import "maps"
import "slices"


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
	
	for {
		args := Task{Filename: ""}
		reply := Task{}

		call("Coordinator.GetTask", &args, &reply)
		if reply.Type == Exit {
			// fmt.Println("No tasks available. Exiting worker.")
			break
		}

		if reply.Type == Wait {
			// fmt.Println("No tasks available. Worker will wait.")
			time.Sleep(1 * time.Second)
			continue
		}

		if reply.Type == Map {
			// fmt.Println("Received filename: ", reply.Filename)

			err := callMapTask(mapf, reply)
			if err != nil {
				log.Fatalf("Error occurred while calling map task: %v", err)
			}

			// Notify the coordinator that the map task is complete
			var statusReply bool
			call("Coordinator.CompleteMapTask", &reply.Id, &statusReply)

			// if statusReply {
			// 	fmt.Println("Map task completed successfully for file: ", reply.Filename)
			// } else {
			// 	fmt.Println("Failed to complete map task for file: ", reply.Filename)
			// }

		}

		if reply.Type == Reduce {
			// fmt.Println("Received reduce task with ID: ", reply.Id)

			err := callReduceTask(reducef, reply)
			if err != nil {
				log.Fatalf("Error occurred while calling map task: %v", err)
			}

			// Notify the coordinator that the reduce task is complete
			var statusReply bool
			call("Coordinator.CompleteReduceTask", &reply.Id, &statusReply)

			// if statusReply {
			// 	fmt.Println("Reduce task completed successfully for Task Id: ", reply.Id)
			// } else {
			// 	fmt.Println("Failed to complete reduce task for Task Id: ", reply.Id)
			// }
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

	buckets := make([][]KeyValue, task.NReduce)
	for _, kv := range kva {
		bucket := ihash(kv.Key) % task.NReduce
		buckets[bucket] = append(buckets[bucket], kv)
	}

	for i := 0; i < task.NReduce; i++ {
		intFileName := fmt.Sprintf("mr-%d-%d", task.Id, i)
		intFile, err := os.OpenFile(intFileName, os.O_CREATE|os.O_WRONLY, 0666)
		if err != nil {
			log.Fatalf("cannot open intermediate file %v", intFileName)
			return err
		}

		enc := json.NewEncoder(intFile)
		for _, kv := range buckets[i] {
			enc.Encode(&kv)
		}

		intFile.Close()
	}

	return nil
}

func callReduceTask(reducef func(string, []string) string, task Task) error {
	kva := []KeyValue{}
	
	for i := 0; i < task.NMap; i++ {
		intFileName := fmt.Sprintf("mr-%d-%d", i, task.Id)

		intFile, err := os.Open(intFileName)
		if err != nil {
			log.Fatalf("cannot open %v", intFileName)
			return err
		}

		dec := json.NewDecoder(intFile)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil && err == io.EOF {
				break
			}
			kva = append(kva, kv)
		}

		intFile.Close()
	}

	valuesByKey := make(map[string][]string)

	for _, kv := range kva {
		valuesByKey[kv.Key] = append(valuesByKey[kv.Key], kv.Value)
	}

	out, err := os.Create(fmt.Sprintf("mr-out-%d", task.Id))
	if err != nil {
		return err
	}
	defer out.Close()

	keys := slices.Collect(maps.Keys(valuesByKey))

	for _, key := range keys {
		result := reducef(key, valuesByKey[key])

		if _, err := fmt.Fprintf(out, "%v %v\n", key, result); err != nil {
			return err
		}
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
