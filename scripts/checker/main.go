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
	Range       *[2]int
	Rows        [][2]int64
}
type operation struct {
	Transaction   []micro
	Client        int
	Call, Ret     int64
	Write, Output *int64
	Unknown       bool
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
			if op.Range != nil {
				lo, hi := op.Range[0], op.Range[1]
				if lo < 0 || hi >= len(state) || lo > hi {
					return false, s
				}
				i := 0
				for k := lo; k <= hi; k++ {
					if state[k] == 0 {
						continue
					}
					if i >= len(op.Rows) || op.Rows[i] != [2]int64{int64(k), state[k]} {
						return false, s
					}
					i++
				}
				if i != len(op.Rows) {
					return false, s
				}
				continue
			}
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

var uncertain = (&porcupine.NondeterministicModel{
	Init: func() []interface{} { return []interface{}{[8]int64{}} },
	Step: func(s, input, output interface{}) []interface{} {
		var possible []interface{}
		if output.(bool) {
			possible = append(possible, s)
		}
		if valid, next := transactional.Step(s, input, nil); valid {
			possible = append(possible, next)
		}
		return possible
	},
}).ToModel()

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
		hasUnknown := false
		var end int64
		for _, op := range run.Operations {
			hasUnknown = hasUnknown || op.Unknown
			if op.Ret > end {
				end = op.Ret
			}
		}
		var history []porcupine.Operation
		for _, op := range run.Operations {
			var input interface{} = op.Write
			var output interface{} = op.Output
			ret := 2 * op.Ret
			if len(op.Transaction) > 0 {
				model = transactional
				input = op.Transaction
				if hasUnknown {
					model = uncertain
					output = op.Unknown
					if op.Unknown {
						ret = 2*end + 2
					}
				}
			}
			history = append(history, porcupine.Operation{ClientId: op.Client, Input: input, Output: output, Call: 2*op.Call + 1, Return: ret})
		}
		fmt.Println(porcupine.CheckOperations(model, history))
	}
	if err := scan.Err(); err != nil {
		panic(err)
	}
}
