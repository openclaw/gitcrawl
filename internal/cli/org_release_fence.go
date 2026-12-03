package cli

const orgFenceContract = "gitcrawl.org-public-grants-flock.v1"

type orgFencePin struct {
	Contract string `json:"dispatch_contract"`
	Dev      string `json:"dispatch_lock_dev"`
	Ino      string `json:"dispatch_lock_ino"`
}
