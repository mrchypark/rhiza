//go:build !rhiza_local_testhooks

package node

func (*Node) observeSQLRetention(string, error) {}
