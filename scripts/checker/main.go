// Read one simulated SQL register history per JSON line and check real-time order.
package main

import (
    "bufio"
    "encoding/json"
    "fmt"
    "os"
    "github.com/anishathalye/porcupine"
)

type operation struct {
    Client int
    Call, Ret int64
    Write, Output *int64
}
var register = porcupine.Model{
    Init: func() interface{} { return int64(0) },
    Step: func(s, in, out interface{}) (bool, interface{}) {
        write, read := in.(*int64), out.(*int64)
        if write != nil {return read == nil, *write}
        return read != nil && *read == s.(int64), s
    },
}
func main() {
    bad := int64(41)
    if porcupine.CheckOperations(register, []porcupine.Operation{
        {ClientId:0,Input:(*int64)(nil),Call:0,Return:1,Output:&bad},
    }) {panic("invalid control history passed")}
    scan:=bufio.NewScanner(os.Stdin)
    scan.Buffer(make([]byte,4096),16<<20)
    for scan.Scan() {
        var run struct { Seed int; Operations []operation }
        if err:=json.Unmarshal(scan.Bytes(),&run); err!=nil {panic(err)}
        var history []porcupine.Operation
        for _, op:=range run.Operations {
            history=append(history,porcupine.Operation{ClientId:op.Client,Input:op.Write,Output:op.Output,Call:2*op.Call+1,Return:2*op.Ret})
        }
        fmt.Println(porcupine.CheckOperations(register,history))
    }
    if err:=scan.Err();err!=nil {panic(err)}
}

