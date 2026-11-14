module github.com/1337kid/MajorProject

go 1.26

toolchain go1.26.0

require (
	github.com/linxGnu/grocksdb v1.10.8
	go.etcd.io/raft/v3 v3.7.0
	google.golang.org/protobuf v1.36.11
)

replace go.etcd.io/raft/v3 => ./raft
