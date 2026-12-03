package main

import (
	"fmt"

	"github.com/linxGnu/grocksdb"
	"go.etcd.io/raft/v3"
)

func main() {
	opts := grocksdb.NewDefaultOptions()
	opts.Destroy()

	fmt.Println("Distributed KV Database")
	fmt.Println("Server starting... (no listener yet)")
	fmt.Printf("raft library linked (%v)\n", raft.ErrStopped)

	select {}
}
