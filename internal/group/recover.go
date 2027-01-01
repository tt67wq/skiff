package group

// deriveSeed = mix(clusterID) ^ mix(nodeID) ^ mix(salt), splitmix64 (§1).
func deriveSeed(clusterID, nodeID, salt uint64) uint64 { return 0 }

// recoverState opens the stores, installs the snapshot, replays the log
// and validates (§3.1). Skeleton: real logic in green.
func (g *Group) recoverState() error { return errNotImplemented }
