package store

// IsIncumbentOrgCodeRepo partitions acquisition by immutable GitHub ID, never
// by mutable name. Only the existing official-main native-code controller
// publishes this repository. The org watcher supplies default-head evidence.
func IsIncumbentOrgCodeRepo(providerID string) bool { return providerID == "1103012935" }
