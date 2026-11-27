// Read one simulated SQL register history per JSON line and check real-time order.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"github.com/anishathalye/porcupine"
	"os"
)

type micro struct {
	Key         int
	Read, Write *int64
}
type operation struct {
	Transaction   []micro
	Client        int
	Call, Ret     int64
	Write, Output *int64
}

var register = porcupine.Model{
	Init: func() interface{} { return int64(0) },
	Step: func(s, in, out interface{}) (bool, interface{}) {
		write, read := in.(*int64), out.(*int64)
		if write != nil {
			return read == nil, *write
		}
		return read != nil && *read == s.(int64), s
	},
}

// Each operation is an entire SQL transaction. A single unpartitioned
// state enforces atomic visibility across keys and read-your-writes.
var transactional = porcupine.Model{
	Init: func() interface{} { return [8]int64{} },
	Step: func(s, in, out interface{}) (bool, interface{}) {
		state := s.([8]int64)
		for _, op := range in.([]micro) {
			if op.Key < 0 || op.Key >= len(state) {
				return false, s
			}
			if op.Write != nil {
				state[op.Key] = *op.Write
			} else if op.Read == nil || *op.Read != state[op.Key] {
				return false, s
			}
		}
		return true, state
	},
}

func main() {
	bad := int64(41)
	if porcupine.CheckOperations(register, []porcupine.Operation{
		{ClientId: 0, Input: (*int64)(nil), Call: 0, Return: 1, Output: &bad},
	}) {
		panic("invalid control history passed")
	}
	scan := bufio.NewScanner(os.Stdin)
	scan.Buffer(make([]byte, 4096), 16<<20)
	for scan.Scan() {
		var run struct {
			Seed       int
			Operations []operation
		}
		if err := json.Unmarshal(scan.Bytes(), &run); err != nil {
			panic(err)
		}
		model := register
		var history []porcupine.Operation
		for _, op := range run.Operations {
			var input interface{} = op.Write
			if len(op.Transaction) > 0 {
				model = transactional
				input = op.Transaction
			}
			history = append(history, porcupine.Operation{ClientId: op.Client, Input: input, Output: op.Output, Call: 2*op.Call + 1, Return: 2 * op.Ret})
		}
		fmt.Println(porcupine.CheckOperations(model, history))
	}
	if err := scan.Err(); err != nil {
		panic(err)
	}
}
