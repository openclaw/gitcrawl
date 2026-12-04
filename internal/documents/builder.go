package documents

import "github.com/openclaw/gitcrawl/internal/store"

func BuildWithContext(thread store.Thread, comments []store.Comment, files []store.PullRequestFile, commits []store.PullRequestCommit) store.Document {
	return store.BuildNativeDocument(thread, comments, files, commits)
}
func LabelNames(raw string) []string { return store.NativeDocumentLabelNames(raw) }

func Build(t store.Thread) store.Document { return BuildWithContext(t, nil, nil, nil) }
func BuildWithComments(t store.Thread, c []store.Comment) store.Document {
	return BuildWithContext(t, c, nil, nil)
}
func labelNames(raw string) []string { return LabelNames(raw) }
