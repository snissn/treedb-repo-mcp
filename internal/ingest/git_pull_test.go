package ingest

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func runTestGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	full := append([]string{"-C", dir}, args...)
	cmd := exec.Command("git", full...)
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
		"GIT_TERMINAL_PROMPT=0",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

// setupMirrorFixture creates a bare origin repo, an author clone to push commits,
// and a clean mirror clone tracking origin/main.
func setupMirrorFixture(t *testing.T) (bareDir, authorDir, mirrorDir string) {
	t.Helper()
	root := t.TempDir()
	bareDir = filepath.Join(root, "origin.git")
	authorDir = filepath.Join(root, "author")
	mirrorDir = filepath.Join(root, "mirror")

	if err := os.MkdirAll(bareDir, 0o755); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, bareDir, "init", "--bare", "-b", "main")

	if out, err := exec.Command("git", "clone", "-q", bareDir, authorDir).CombinedOutput(); err != nil {
		t.Fatalf("clone author: %v\n%s", err, string(out))
	}
	runTestGit(t, authorDir, "checkout", "-B", "main")
	if err := os.WriteFile(filepath.Join(authorDir, "README.md"), []byte("# Initial\n\nBaseline note.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, authorDir, "add", "README.md")
	runTestGit(t, authorDir, "commit", "-q", "-m", "initial commit")
	runTestGit(t, authorDir, "push", "-q", "-u", "origin", "main")

	if out, err := exec.Command("git", "clone", "-q", "-b", "main", bareDir, mirrorDir).CombinedOutput(); err != nil {
		t.Fatalf("clone mirror: %v\n%s", err, string(out))
	}
	return bareDir, authorDir, mirrorDir
}

func pushCommit(t *testing.T, authorDir, relPath, content, msg string) string {
	t.Helper()
	abs := filepath.Join(authorDir, relPath)
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(abs, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, authorDir, "add", relPath)
	runTestGit(t, authorDir, "commit", "-q", "-m", msg)
	runTestGit(t, authorDir, "push", "-q", "origin", "main")
	return runTestGit(t, authorDir, "rev-parse", "HEAD")
}

func TestPullRepoFastForward_AdvancesCleanMirror(t *testing.T) {
	_, authorDir, mirrorDir := setupMirrorFixture(t)
	ctx := context.Background()

	oldHead := GitHeadSHA(mirrorDir)
	newHead := pushCommit(t, authorDir, "docs/update.md", "# Update\n\nFresh commit landed.\n", "add update")

	res, err := PullRepoFastForward(ctx, mirrorDir, "", "")
	if err != nil {
		t.Fatalf("PullRepoFastForward: %v", err)
	}
	if !res.Updated || res.OldHeadSHA != oldHead || res.NewHeadSHA != newHead || res.Remote != "origin" || res.Branch != "main" {
		t.Fatalf("unexpected pull result: %+v (want %s -> %s)", res, oldHead, newHead)
	}
	if got := GitHeadSHA(mirrorDir); got != newHead {
		t.Fatalf("mirror HEAD = %s, want %s", got, newHead)
	}
	if _, err := os.Stat(filepath.Join(mirrorDir, "docs/update.md")); err != nil {
		t.Fatalf("expected docs/update.md after fast-forward: %v", err)
	}

	// Second call with no new commits must be a clean no-op.
	res2, err := PullRepoFastForward(ctx, mirrorDir, "", "")
	if err != nil {
		t.Fatalf("second PullRepoFastForward: %v", err)
	}
	if res2.Updated || res2.Skipped != "" || res2.NewHeadSHA != newHead {
		t.Fatalf("expected no-op second pull, got %+v", res2)
	}
}

func TestPullRepoFastForward_SkipsDirtyWorktree(t *testing.T) {
	_, authorDir, mirrorDir := setupMirrorFixture(t)
	ctx := context.Background()
	oldHead := GitHeadSHA(mirrorDir)
	_ = pushCommit(t, authorDir, "new.md", "# New\n", "upstream commit")

	// 1. Tracked modification.
	readme := filepath.Join(mirrorDir, "README.md")
	dirtyContent := "# Local uncommitted edit\n"
	if err := os.WriteFile(readme, []byte(dirtyContent), 0o644); err != nil {
		t.Fatal(err)
	}
	res, err := PullRepoFastForward(ctx, mirrorDir, "", "")
	if err != nil {
		t.Fatalf("dirty pull returned error: %v", err)
	}
	if res.Updated || res.Skipped != "dirty_worktree" {
		t.Fatalf("expected skipped=dirty_worktree, got %+v", res)
	}
	if got := GitHeadSHA(mirrorDir); got != oldHead {
		t.Fatalf("dirty checkout HEAD mutated: got %s want %s", got, oldHead)
	}
	raw, _ := os.ReadFile(readme)
	if string(raw) != dirtyContent {
		t.Fatalf("dirty file content was altered: %q", string(raw))
	}

	// Restore tracked file, test untracked non-ignored file.
	runTestGit(t, mirrorDir, "checkout", "--", "README.md")
	untracked := filepath.Join(mirrorDir, "scratch.md")
	if err := os.WriteFile(untracked, []byte("untracked\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	res2, err := PullRepoFastForward(ctx, mirrorDir, "", "")
	if err != nil {
		t.Fatalf("untracked pull returned error: %v", err)
	}
	if res2.Updated || res2.Skipped != "dirty_worktree" {
		t.Fatalf("expected skipped=dirty_worktree for untracked file, got %+v", res2)
	}
}

func TestPullRepoFastForward_SkipsDetachedUnpushedAndMismatch(t *testing.T) {
	_, authorDir, mirrorDir := setupMirrorFixture(t)
	ctx := context.Background()
	oldHead := GitHeadSHA(mirrorDir)
	_ = pushCommit(t, authorDir, "next.md", "# Next\n", "upstream")

	// Branch mismatch when --git-branch explicitly pins another branch.
	runTestGit(t, mirrorDir, "checkout", "-q", "-b", "local-feature")
	resMismatch, err := PullRepoFastForward(ctx, mirrorDir, "", "main")
	if err != nil || resMismatch.Updated || resMismatch.Skipped != "branch_mismatch" {
		t.Fatalf("expected branch_mismatch skip, got %+v, err=%v", resMismatch, err)
	}

	// Unpushed local branch with no upstream and no --git-branch override.
	resNoUp, err := PullRepoFastForward(ctx, mirrorDir, "", "")
	if err != nil || resNoUp.Updated || resNoUp.Skipped != "no_upstream" {
		t.Fatalf("expected no_upstream skip, got %+v, err=%v", resNoUp, err)
	}

	// Detached HEAD.
	runTestGit(t, mirrorDir, "checkout", "-q", "--detach", oldHead)
	resDetached, err := PullRepoFastForward(ctx, mirrorDir, "", "")
	if err != nil || resDetached.Updated || resDetached.Skipped != "detached_head" {
		t.Fatalf("expected detached_head skip, got %+v, err=%v", resDetached, err)
	}
}

func TestPullRepoFastForward_SkipsNonGitUnbornNoRemoteAndMergeInProgress(t *testing.T) {
	ctx := context.Background()

	// Non-git directory.
	resNonGit, err := PullRepoFastForward(ctx, t.TempDir(), "", "")
	if err != nil || resNonGit.Skipped != "not_a_git_repo" {
		t.Fatalf("expected not_a_git_repo skip, got %+v, err=%v", resNonGit, err)
	}

	// Unborn HEAD (git init without commits).
	unbornDir := t.TempDir()
	runTestGit(t, unbornDir, "init", "-q", "-b", "main")
	resUnborn, err := PullRepoFastForward(ctx, unbornDir, "", "")
	if err != nil || resUnborn.Skipped != "unborn_head" {
		t.Fatalf("expected unborn_head skip, got %+v, err=%v", resUnborn, err)
	}

	// Repo with commit and explicit branch, but missing remote.
	if err := os.WriteFile(filepath.Join(unbornDir, "a.md"), []byte("# A\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, unbornDir, "add", "a.md")
	runTestGit(t, unbornDir, "commit", "-q", "-m", "first")
	resNoRemote, err := PullRepoFastForward(ctx, unbornDir, "origin", "main")
	if err != nil || resNoRemote.Skipped != "no_remote" {
		t.Fatalf("expected no_remote skip, got %+v, err=%v", resNoRemote, err)
	}

	// Merge in progress marker.
	_, _, mirrorDir := setupMirrorFixture(t)
	if err := os.WriteFile(filepath.Join(mirrorDir, ".git", "MERGE_HEAD"), []byte(GitHeadSHA(mirrorDir)+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	resMerge, err := PullRepoFastForward(ctx, mirrorDir, "", "")
	if err != nil || resMerge.Skipped != "git_operation_in_progress" {
		t.Fatalf("expected git_operation_in_progress skip, got %+v, err=%v", resMerge, err)
	}
}

func TestPullRepoFastForward_RejectsDivergedHistoryAndFlagInjection(t *testing.T) {
	_, authorDir, mirrorDir := setupMirrorFixture(t)
	ctx := context.Background()

	// Reject flag-like remote/branch arguments immediately.
	if _, err := PullRepoFastForward(ctx, mirrorDir, "--upload-pack=evil", "main"); err == nil {
		t.Fatalf("expected error for flag-like remote")
	}
	if _, err := PullRepoFastForward(ctx, mirrorDir, "origin", "-main"); err == nil {
		t.Fatalf("expected error for flag-like branch")
	}

	// Create divergent local commit on mirror and upstream commit on origin.
	_ = pushCommit(t, authorDir, "upstream.md", "# Upstream\n", "upstream commit")
	if err := os.WriteFile(filepath.Join(mirrorDir, "local.md"), []byte("# Local\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, mirrorDir, "add", "local.md")
	runTestGit(t, mirrorDir, "commit", "-q", "-m", "local divergent commit")
	localHead := GitHeadSHA(mirrorDir)

	res, err := PullRepoFastForward(ctx, mirrorDir, "", "")
	if err == nil {
		t.Fatalf("expected non-fast-forward error on diverged history, got %+v", res)
	}
	if res.Updated || GitHeadSHA(mirrorDir) != localHead {
		t.Fatalf("diverged checkout must remain untouched: head=%s want=%s res=%+v", GitHeadSHA(mirrorDir), localHead, res)
	}
}
